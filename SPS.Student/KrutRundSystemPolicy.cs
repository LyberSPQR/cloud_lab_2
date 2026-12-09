using SPS.Abstractions;

namespace SPS.Student;

public sealed class KrutRundSystemPolicy : ISystemPolicy
{
    // ---------------------------------------------------------------- константы
    private const double HalfPatienceFull = 15;      // до этого возраста Generate-клиент точно ждёт (с)
    private const double PatienceModelMax = 45;      // после этого считаем, что клиент ушёл (модель)
    private const double JobRejectAge = 55;          // старше — задание бессмысленно держать
    private const double PreviewRejectAge = 3.0;     // дольше Preview не живёт
    private const double KeyRateTau = 20;            // постоянная затухания частоты ключа (с)
    private const double CacheSafetyMs = 5;          // запас при проверке свежести (доставка +2 мс)
    private const double WorkerHeartbeatStale = 3.0; // пропуск heartbeat, после которого закрываем воркера
    private const double JobHeartbeatStale = 4.0;    // пропуск heartbeat, после которого возвращаем задание
    private const int BaseApis = 1;
    private const int MinWorkers = 2;
    private const double ScaleDownHold = 20;         // сколько секунд держим пик спроса перед сокращением

    private static readonly double[] JoinLimitSeconds = { 0.35, 0.9, 0.0 }; // по RequestKind

    // ---------------------------------------------------------------- состояние
    private TimeSpan _now;
    private SystemSettings? _settings;
    private RequestInfo? _routing;                   // последний запрос, для которого вот-вот вызовется GetTimeout
    private readonly Dictionary<long, RpcState> _rpcStates = new();
    private readonly Dictionary<string, KeyStat> _keys = new();
    private readonly TimeSpan[] _maxAge = new TimeSpan[3];
    private readonly Queue<TimeSpan> _genArrivals = new();
    private double _meanWork = 3.0;
    private readonly Dictionary<long, TimeSpan> _readyAt = new();
    private readonly Dictionary<long, TimeSpan> _blockedAt = new();
    private readonly Dictionary<long, TimeSpan> _reopenedAt = new();
    private readonly Queue<(TimeSpan At, int Workers)> _workerDemand = new();

    private readonly RpcPolicyImpl _rpc;

    public KrutRundSystemPolicy() { _rpc = new RpcPolicyImpl(this); }

    public IRequestPolicy RpcPolicy => _rpc;

    // ---------------------------------------------------------------- вспомогательные типы
    private sealed class KeyStat
    {
        public double Count;
        public TimeSpan Last;
        public decimal Revenue;
        public RequestKind Kind;
    }

    private sealed class RpcState
    {
        public RequestKind Kind;
        public double SpentMs;
    }

    private void Touch(TimeSpan now) { if (now > _now) _now = now; }

    // ---------------------------------------------------------------- бюджет обработки
    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        Touch(request.CreatedAt);
        if (request.Kind == RequestKind.Generate)
        {
            _genArrivals.Enqueue(request.CreatedAt);
            _meanWork = 0.9 * _meanWork + 0.1 * Math.Max(0.1, request.EstimatedWorkSeconds);
        }
        // Чуть больше максимального терпения типа — дальше работа не принесёт денег.
        return request.Kind switch
        {
            RequestKind.Metadata => TimeSpan.FromSeconds(1.6),
            RequestKind.Preview => TimeSpan.FromSeconds(3.1),
            _ => TimeSpan.FromSeconds(62)
        };
    }

    // ---------------------------------------------------------------- кэш
    private double KeyRate(KeyStat st, TimeSpan now)
        => st.Count * Math.Exp(-Math.Max(0, (now - st.Last).TotalSeconds) / KeyRateTau) / KeyRateTau;

    private void TouchKey(RequestInfo q, TimeSpan now)
    {
        if (!_keys.TryGetValue(q.ResourceKey, out var st)) { st = new KeyStat(); _keys[q.ResourceKey] = st; }
        st.Count = st.Count * Math.Exp(-Math.Max(0, (now - st.Last).TotalSeconds) / KeyRateTau) + 1;
        st.Last = now;
        st.Revenue = q.Revenue;
        st.Kind = q.Kind;
        int k = (int)q.Kind;
        if (q.MaxDataAge > _maxAge[k]) _maxAge[k] = q.MaxDataAge;
    }

    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        Touch(context.Now);
        var q = context.Request;
        TouchKey(q, context.Now);

        // 1) Свежая запись: проверяем требование именно этого клиента.
        if (context.Entry != null)
        {
            double ageMs = (context.Now - context.Entry.SourceObservedAt).TotalMilliseconds;
            if (ageMs + CacheSafetyMs <= q.MaxDataAge.TotalMilliseconds)
                return CacheReadDecision.ServeCached();
        }

        // 2) Присоединяемся к самой свежей идущей загрузке, если она ещё "молодая".
        //    Данные загрузки наблюдаются при её завершении, поэтому свежесть не страдает.
        double limit = JoinLimitSeconds[(int)q.Kind];
        FetchInfo? best = null;
        foreach (var f in context.PendingFetches)
        {
            if ((context.Now - f.StartedAt).TotalSeconds > limit) continue;
            if (best == null || f.StartedAt > best.StartedAt) best = f;
        }
        if (best != null) return CacheReadDecision.JoinFetch(best.Id);

        // 3) Иначе новая загрузка.
        _routing = q;
        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        Touch(context.Now);
        var v = context.Value;
        _keys.TryGetValue(v.Key, out var st);
        int kind = st != null ? (int)st.Kind : (v.SizeBytes > 4096 ? 1 : 0);
        double maxAge = _maxAge[kind] > TimeSpan.Zero ? _maxAge[kind].TotalSeconds : 2.0;
        // Запись полезна, пока она подходит хотя бы под самое мягкое требование свежести.
        var ttl = TimeSpan.FromSeconds(Math.Clamp(maxAge, 0.25, 30));

        long retained = 0;
        foreach (var e in context.Entries) if (e.Key != v.Key) retained += e.SizeBytes;
        if (v.SizeBytes <= context.CapacityBytes - retained)
            return CacheWriteDecision.Retain(ttl);

        // Не помещается: считаем "ценность" = частота * цена, вытесняем наименее ценное на байт.
        double newValue = st != null ? KeyRate(st, context.Now) * (double)st.Revenue : 0;
        var candidates = new List<(string Key, long Size, double Value)>();
        foreach (var e in context.Entries)
        {
            if (e.Key == v.Key) continue;
            double val = _keys.TryGetValue(e.Key, out var es) ? KeyRate(es, context.Now) * (double)es.Revenue : 0;
            candidates.Add((e.Key, e.SizeBytes, val));
        }
        candidates.Sort((a, b) => (a.Value / a.Size).CompareTo(b.Value / b.Size));

        double evictedValue = 0;
        var evict = new List<string>();
        long need = v.SizeBytes - (context.CapacityBytes - retained);
        long freed = 0;
        foreach (var c in candidates)
        {
            if (freed >= need) break;
            evict.Add(c.Key);
            freed += c.Size;
            evictedValue += c.Value;
        }
        if (freed < need || evictedValue >= newValue) return CacheWriteDecision.Skip();
        return CacheWriteDecision.Retain(ttl, evict.ToArray());
    }

    // ---------------------------------------------------------------- API: выбор и здоровье
    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        Touch(context.Now);
        var q = context.Request;
        double age = (context.Now - q.CreatedAt).TotalSeconds;
        if (q.Kind == RequestKind.Preview && age > PreviewRejectAge) return EndpointSelectionDecision.Reject();
        if (q.Kind == RequestKind.Generate && age > JobRejectAge) return EndpointSelectionDecision.Reject();
        if (context.Endpoints.Count == 0) return null;

        EndpointInfo? best = null;
        double bestLoad = double.MaxValue;
        foreach (var e in context.Endpoints)
        {
            double load = (e.OutstandingCalls + 1.0) / (Math.Max(0.1, e.Speed) * Math.Max(1, e.Slots));
            load += random.NextDouble() * 1e-6;
            if (load < bestLoad) { bestLoad = load; best = e; }
        }
        _routing = q;
        return EndpointSelectionDecision.Assign(best!.Id);
    }

    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        Touch(context.Now);
        var ep = context.Endpoint;
        if (ep.Role == InstanceRole.Worker) return ReviewWorker(context);

        // ---- API ----
        var now = context.Now;
        _blockedAt.TryGetValue(ep.Id, out var blockedAt);
        _reopenedAt.TryGetValue(ep.Id, out var reopenedAt);

        if (ep.Mode != EndpointMode.AllowTraffic)
        {
            // Ищем успешную пробу, выполненную уже после закрытия.
            foreach (var r in context.RecentResults)
                if (r.IsProbe && r.Outcome == RequestOutcome.Success && r.Time >= blockedAt)
                {
                    _blockedAt.Remove(ep.Id);
                    _reopenedAt[ep.Id] = now;
                    return EndpointDecision.Allow();
                }
            return EndpointDecision.Probe();
        }

        int fail = 0, ok = 0;
        foreach (var r in context.RecentResults)
        {
            if (r.IsProbe || (now - r.Time).TotalSeconds > 4 || r.Time <= reopenedAt) continue;
            if (r.Outcome == RequestOutcome.Success) ok++;
            else if (r.Outcome is RequestOutcome.Timeout or RequestOutcome.Unavailable) fail++;
        }
        if (fail >= 3 && fail >= ok)
        {
            _blockedAt[ep.Id] = now;
            return EndpointDecision.Probe();
        }
        return EndpointDecision.Allow();
    }

    private bool WorkerHealthy(EndpointInfo w, TimeSpan now)
    {
        if (w.LastHeartbeat is { } hb) return (now - hb).TotalSeconds <= WorkerHeartbeatStale;
        if (_readyAt.TryGetValue(w.Id, out var ready)) return (now - ready).TotalSeconds <= WorkerHeartbeatStale + 0.5;
        return true;
    }

    private EndpointDecision ReviewWorker(EndpointContext context)
    {
        // У воркеров нет вызовов — только heartbeat. Нет heartbeat → не отдаём новые задания.
        return WorkerHealthy(context.Endpoint, context.Now) ? EndpointDecision.Allow() : EndpointDecision.Block();
    }

    // ---------------------------------------------------------------- задания
    private static double Survive(double tSeconds)
    {
        if (tSeconds <= HalfPatienceFull) return 1.0;
        if (tSeconds >= PatienceModelMax) return 0.0;
        return (PatienceModelMax - tSeconds) / (PatienceModelMax - HalfPatienceFull);
    }

    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        Touch(context.Now);
        var now = context.Now;

        // Совсем безнадёжные задания снимаем, чтобы не копить мусор.
        foreach (var j in context.QueuedJobs)
            if ((now - j.Request.CreatedAt).TotalSeconds > JobRejectAge)
                return JobAssignmentDecision.Reject(j.Id);

        EndpointInfo? worker = null;
        foreach (var w in context.AvailableWorkers)
        {
            if (w.Mode != EndpointMode.AllowTraffic || !WorkerHealthy(w, now)) continue;
            if (worker == null || w.Speed > worker.Speed) worker = w;
        }
        if (worker == null || context.QueuedJobs.Count == 0) return null;

        JobInfo? best = null;
        double bestScore = -1;
        foreach (var j in context.QueuedJobs)
        {
            double age = (now - j.Request.CreatedAt).TotalSeconds;
            double work = Math.Max(0.05, j.Request.EstimatedWorkSeconds) / Math.Max(0.1, worker.Speed);
            double s = Survive(age + work);
            if (s <= 0) continue;
            double score = (double)j.Request.Revenue * s / work;
            if (score > bestScore) { bestScore = score; best = j; }
        }
        return best == null ? null : JobAssignmentDecision.Assign(best.Id, worker.Id);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        Touch(context.Now);
        var j = context.Job;
        var reference = j.LastHeartbeat ?? j.AssignedAt ?? context.Now;
        bool silent = (context.Now - reference).TotalSeconds > JobHeartbeatStale;
        bool worthIt = (context.Now - j.Request.CreatedAt).TotalSeconds < PatienceModelMax;
        // Слишком ранний возврат создаёт дубль работы, поэтому ждём несколько пропущенных heartbeat.
        return silent && worthIt ? JobRecoveryDecision.RequeueAfter(TimeSpan.FromMilliseconds(100))
                                 : JobRecoveryDecision.KeepWaiting();
    }

    // ---------------------------------------------------------------- ёмкость
    private double GenerateRate(TimeSpan now)
    {
        while (_genArrivals.Count > 0 && (now - _genArrivals.Peek()).TotalSeconds > 15) _genArrivals.Dequeue();
        double window = Math.Min(15, Math.Max(2, now.TotalSeconds));
        return _genArrivals.Count / window;
    }

    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        Touch(context.Now);
        var s = context.Settings;
        _settings = s;
        var now = context.Now;

        int apis = Math.Min(BaseApis, s.MaximumApis);
        int maxWorkers = Math.Min(s.MaximumWorkers, (s.ComputeUnitLimit - apis * s.Api.ComputeUnits) / s.Worker.ComputeUnits);
        maxWorkers = Math.Max(0, maxWorkers);

        // Работа в очереди, которая ещё имеет шанс принести деньги.
        double backlog = 0;
        foreach (var j in context.QueuedJobs)
            if ((now - j.Request.CreatedAt).TotalSeconds < PatienceModelMax)
                backlog += Math.Max(0.1, j.Request.EstimatedWorkSeconds);

        double speed = 1.0;
        double need = GenerateRate(now) * _meanWork / 0.9 / speed + backlog / 12.0 / speed;
        int raw = (int)Math.Ceiling(need);

        // Держим недавний пик, чтобы не дёргать серверы туда-сюда (запуск стоит денег и времени).
        _workerDemand.Enqueue((now, raw));
        while (_workerDemand.Count > 0 && (now - _workerDemand.Peek().At).TotalSeconds > ScaleDownHold) _workerDemand.Dequeue();
        int held = raw;
        foreach (var d in _workerDemand) held = Math.Max(held, d.Workers);

        int workers = Math.Clamp(held, Math.Min(MinWorkers, maxWorkers), maxWorkers);

        // Если остались вычислительные единицы и API захлёбываются — добавляем API.
        if (context.PendingCalls > 12 * apis && apis < s.MaximumApis &&
            (apis + 1) * s.Api.ComputeUnits + workers * s.Worker.ComputeUnits <= s.ComputeUnitLimit)
            apis++;

        // Страховка: единственный API закрыт после сбоя (или упал) — поднимаем запасной, пока не вернётся.
        int usableApis = 0;
        foreach (var i in context.Instances)
            if (i.Role == InstanceRole.Api &&
                (i.State == InstanceState.Starting || i.State == InstanceState.Ready && i.Mode == EndpointMode.AllowTraffic))
                usableApis++;
        if (usableApis == 0 && apis < s.MaximumApis &&
            (apis + 1) * s.Api.ComputeUnits + workers * s.Worker.ComputeUnits <= s.ComputeUnitLimit)
            apis++;

        return new CapacityPlan(apis, workers);
    }

    // ---------------------------------------------------------------- наблюдения
    public void Observe(SystemObservation observation)
    {
        Touch(observation.Now);
        switch (observation.Kind)
        {
            case ObservationKind.SimulationStarted:
                if (observation.Settings != null) _settings = observation.Settings;
                break;
            case ObservationKind.InstanceReady:
                if (observation.EndpointId is { } id) _readyAt[id] = observation.Now;
                break;
            case ObservationKind.InstanceStopped:
                if (observation.EndpointId is { } sid)
                {
                    _readyAt.Remove(sid); _blockedAt.Remove(sid); _reopenedAt.Remove(sid);
                }
                break;
        }
    }

    // ---------------------------------------------------------------- RPC-политика (из Lab1)
    private sealed class RpcPolicyImpl : IRequestPolicy
    {
        // Параметры по типу запроса: терпение клиентов и стоимость ошибки разные.
        private sealed class Tune
        {
            public double InitMs, MinMs, MaxMs, LimitMs, GrowthPerAttempt = 1.25, FallbackDelayMs;
            public int MaxAttempts;
            public double TokensInit, TokensMax, TokensPerSuccess;
        }

        private sealed class Kind
        {
            public Tune T = null!;
            public bool HasSample;
            public double Srtt, Rttvar;
            public double Scale = 1.0;
            public double Tokens;
        }

        private readonly KrutRundSystemPolicy _o;
        private readonly Kind[] _k;

        public RpcPolicyImpl(KrutRundSystemPolicy owner)
        {
            _o = owner;
            _k = new[]
            {
                Make(new Tune { InitMs = 150, MinMs = 80, MaxMs = 450, LimitMs = 1250, MaxAttempts = 3, FallbackDelayMs = 30,
                    TokensInit = 10, TokensMax = 20, TokensPerSuccess = 0.2 }),
                Make(new Tune { InitMs = 300, MinMs = 150, MaxMs = 900, LimitMs = 2600, MaxAttempts = 3, FallbackDelayMs = 50,
                    TokensInit = 10, TokensMax = 20, TokensPerSuccess = 0.2 }),
                Make(new Tune { InitMs = 700, MinMs = 300, MaxMs = 4000, LimitMs = 40000, MaxAttempts = 5, FallbackDelayMs = 150,
                    TokensInit = 15, TokensMax = 30, TokensPerSuccess = 0.5 }),
            };
        }

        private static Kind Make(Tune t) => new() { T = t, Tokens = t.TokensInit };

        private RpcState State(long rpcId)
        {
            if (_o._rpcStates.TryGetValue(rpcId, out var st)) return st;
            var info = _o._routing;
            st = new RpcState
            {
                Kind = info?.Kind ?? RequestKind.Preview,
                SpentMs = info == null ? 0 : Math.Max(0, (_o._now - info.CreatedAt).TotalMilliseconds)
            };
            _o._routing = null;
            _o._rpcStates[rpcId] = st;
            return st;
        }

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            var st = State(context.RequestId);
            var k = _k[(int)st.Kind];
            double baseMs = k.HasSample ? k.Srtt + 4 * k.Rttvar : k.T.InitMs;
            double ms = baseMs * k.Scale * Math.Pow(k.T.GrowthPerAttempt, context.Attempt - 1);
            return TimeSpan.FromMilliseconds(Math.Clamp(ms, k.T.MinMs, k.T.MaxMs));
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            var st = State(observation.RequestId);
            var k = _k[(int)st.Kind];
            st.SpentMs += observation.Elapsed.TotalMilliseconds;

            if (observation.Outcome == RequestOutcome.Success)
            {
                Update(k, observation.Elapsed.TotalMilliseconds);
                k.Scale = Math.Max(1.0, k.Scale * 0.995);
                k.Tokens = Math.Min(k.T.TokensMax, k.Tokens + k.T.TokensPerSuccess);
                _o._rpcStates.Remove(observation.RequestId);
                return RetryDecision.NoRetry();
            }

            if (observation.Outcome == RequestOutcome.Timeout) k.Scale = Math.Min(6.0, k.Scale * 1.15);

            // Stale/PolicyRejected повтором не лечатся.
            if (observation.Outcome is RequestOutcome.Stale or RequestOutcome.PolicyRejected) return Stop(observation.RequestId);
            if (observation.Attempt >= k.T.MaxAttempts || k.Tokens < 1.0) return Stop(observation.RequestId);

            double baseDelay = k.HasSample ? 0.5 * k.Srtt : k.T.FallbackDelayMs;
            double delay = Math.Min(500, baseDelay * Math.Pow(2, observation.Attempt - 1)) * (0.5 + random.NextDouble());
            double typical = k.HasSample ? k.Srtt : k.T.InitMs / 2;
            // Дедлайн: если на повтор уже не хватит времени жизни клиента — не тратим ресурсы.
            if (st.SpentMs + delay + typical > k.T.LimitMs) return Stop(observation.RequestId);

            k.Tokens -= 1.0;
            st.SpentMs += delay;
            return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(delay));
        }

        private RetryDecision Stop(long id)
        {
            _o._rpcStates.Remove(id);
            return RetryDecision.NoRetry();
        }

        private static void Update(Kind k, double sampleMs)
        {
            if (!k.HasSample) { k.Srtt = sampleMs; k.Rttvar = sampleMs / 2; k.HasSample = true; return; }
            k.Rttvar = 0.75 * k.Rttvar + 0.25 * Math.Abs(k.Srtt - sampleMs);
            k.Srtt = 0.875 * k.Srtt + 0.125 * sampleMs;
        }
    }
}
