using LightMQ.Options;
using LightMQ.Transport;
using Microsoft.Extensions.Options;
using Newtonsoft.Json;
using StackExchange.Redis;

namespace LightMQ.Storage.Redis;

public partial class RedisStorageProvider : IStorageProvider, IMessageLeaseStorage, ILeaseBatchStorage, IRandomQueueStorage, IDisposable
{
    private readonly IOptions<LightMQOptions> _mqOptions;
    private readonly IOptions<RedisOptions> _redisOptions;
    private readonly Lazy<IConnectionMultiplexer> _connection;
    private readonly bool _ownsConnection;

    public RedisStorageProvider(IOptions<LightMQOptions> mqOptions, IOptions<RedisOptions> redisOptions)
    {
        _mqOptions = mqOptions;
        _redisOptions = redisOptions;
        var shared = redisOptions.Value.Connection;
        _ownsConnection = shared == null;
        _connection = new Lazy<IConnectionMultiplexer>(() =>
        {
            if (shared != null) return shared;
            var configuration = ConfigurationOptions.Parse(redisOptions.Value.ConnectionString);
            configuration.AbortOnConnectFail = false;
            return ConnectionMultiplexer.Connect(configuration);
        });
    }

    public void Dispose()
    {
        if (_ownsConnection && _connection.IsValueCreated) _connection.Value.Dispose();
    }

    private IDatabase GetDb() => _connection.Value.GetDatabase();

    private string Prefix(string topic) => $"{_redisOptions.Value.KeyPrefix}:{topic}:";
    private string ResetLeaseKey => $"{_redisOptions.Value.KeyPrefix}:lightmq:reset:lease";
    private static readonly string NodeId = Guid.NewGuid().ToString("N");
    private long Expiry => Math.Max(1, (long)_mqOptions.Value.MessageExpireDuration.TotalMilliseconds);

    // active 的 score 是各队列队首的可执行时间，空字符串表示默认队列。
    // 旧版 :queues 只在升级时分批消化，不再每轮扫描历史队列。
    private const string Index = """
        local p = KEYS[1]
        local active = p .. 'active'
        local processing = p .. 'processing'
        local function pending(q)
            if q == '' then return p .. 'pending' end
            return p .. 'pending:q:' .. q
        end
        local function refresh(q)
            local first = redis.call('ZRANGE', pending(q), 0, 0, 'WITHSCORES')
            if #first > 0 then redis.call('ZADD', active, first[2], q)
            else redis.call('ZREM', active, q) end
        end
        local function migrate()
            if redis.call('EXISTS', p .. 'queues') == 1 then
                for i = 1, 128 do
                    local q = redis.call('SPOP', p .. 'queues')
                    if not q then break end
                    refresh(q)
                end
            end
            if not redis.call('ZSCORE', active, '') and redis.call('EXISTS', p .. 'pending') == 1 then
                refresh('')
            end
        end

        """;

    // 通知失败不能使已经持久化的消息被报告为发布失败。通道按数据库及 Topic 隔离。
    private string NotificationChannel(string topic) => _redisOptions.Value.EnableNotifications
        ? $"{Prefix(topic)}notify:{GetDb().Database}" : "";

    private const string Publish = Index + """
        local id, q, due, ttl = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
        local state = p .. 'state:' .. id
        if redis.call('ZSCORE', processing, id) then return redis.error_reply('Message already processing') end
        redis.call('SET', p .. 'msg:' .. id, ARGV[5])
        redis.call('HSET', state, 'queue', q, 'status', ARGV[6], 'retry', ARGV[7], 'lease', '')
        redis.call('PERSIST', state)
        redis.call('ZADD', pending(q), due, id)
        refresh(q)
        if ARGV[8] ~= '' then redis.pcall('PUBLISH', ARGV[8], '1') end
        return 1
        """;

    private Task PublishAsync(IDatabaseAsync db, Message message) => db.ScriptEvaluateAsync(Publish,
        [Prefix(message.Topic)], [message.Id, message.Queue ?? "", message.ExecutableTime.Ticks, Expiry,
            JsonConvert.SerializeObject(new { message.Id, message.Topic, message.Data, message.Header,
                message.CreateTime, message.UpdateTime, message.Queue }), (int)message.Status, message.RetryCount, NotificationChannel(message.Topic)]);

    public Task PublishNewMessageAsync(Message message, CancellationToken cancellationToken = default)
        => PublishAsync(GetDb(), message);

    public Task PublishNewMessageAsync(Message message, object transaction, CancellationToken cancellationToken = default)
        => PublishAsync(transaction as IDatabase ?? GetDb(), message);

    public Task PublishNewMessagesAsync(List<Message> messages) => PublishManyAsync(GetDb(), messages);

    public Task PublishNewMessagesAsync(List<Message> messages, object transaction)
        => PublishManyAsync(transaction as IDatabase ?? GetDb(), messages);

    private Task PublishManyAsync(IDatabase db, List<Message> messages)
    {
        if (messages.Count == 0) return Task.CompletedTask;
        var batch = db.CreateBatch();
        var tasks = messages.Select(message => PublishAsync(batch, message)).ToArray();
        batch.Execute();
        return Task.WhenAll(tasks);
    }

    private const string Poll = Index + """
        migrate()
        local now, limit = ARGV[1], tonumber(ARGV[2])
        local function nextDue()
            local head = redis.call('ZRANGE', active, 0, 0, 'WITHSCORES')
            if #head > 0 and tonumber(head[2]) > tonumber(now) then return {head[2]} end
            return {}
        end
        local selected = ARGV[4]
        if ARGV[3] == 'random' then
            local n = redis.call('ZCOUNT', active, '-inf', now)
            if n == 0 then return nextDue() end
            local previous = redis.call('ZRANK', active, selected)
            local skip = n > 1 and previous and previous < n
            local rank = tonumber(ARGV[6]) % (skip and (n - 1) or n)
            if skip and rank >= previous then rank = rank + 1 end
            selected = redis.call('ZRANGE', active, rank, rank)[1]
        end
        local result, attempts = {}, 0
        while #result < limit * 3 and attempts < limit + 128 do
            attempts = attempts + 1
            local q = selected
            if ARGV[3] == 'all' then
                local first = redis.call('ZRANGEBYSCORE', active, '-inf', now, 'LIMIT', 0, 1)
                if #first == 0 then break end
                q = first[1]
            end
            local key = pending(q)
            local ids = redis.call('ZRANGEBYSCORE', key, '-inf', now, 'LIMIT', 0, 1)
            if #ids == 0 then
                refresh(q)
                if ARGV[3] ~= 'all' then break end
            else
                local id = ids[1]
                local body, state = p .. 'msg:' .. id, p .. 'state:' .. id
                local json = redis.call('GET', body)
                redis.call('ZREM', key, id)
                refresh(q)
                if json and not redis.call('ZSCORE', processing, id) then
                    local lease = ARGV[5] .. ':' .. attempts
                    local retry = redis.call('HGET', state, 'retry') or ''
                    redis.call('HSET', state, 'lease', lease, 'status', 1, 'queue', q)
                    redis.call('PERSIST', body)
                    redis.call('PERSIST', state)
                    redis.call('ZADD', processing, now, id)
                    table.insert(result, json)
                    table.insert(result, lease)
                    table.insert(result, retry)
                end
            end
        end
        if #result == 0 then return nextDue() end
        return result
        """;

    public async Task<Message?> PollNewMessageAsync(string topic, CancellationToken cancellationToken = default)
        => (await PollNewMessagesAsync(topic, 1, cancellationToken)).FirstOrDefault();

    public async Task<Message?> PollNewMessageAsync(string topic, string? queue, CancellationToken cancellationToken = default)
        => (await PollNewMessagesAsync(topic, queue, 1, cancellationToken)).FirstOrDefault();

    public Task<List<Message>> PollNewMessagesAsync(string topic, int count, CancellationToken cancellationToken = default)
        => ClaimAsync(topic, "all", null, count, cancellationToken);

    public Task<List<Message>> PollNewMessagesAsync(string topic, string? queue, int count, CancellationToken cancellationToken = default)
        => ClaimAsync(topic, "queue", queue, count, cancellationToken);

    public Task<List<Message>> ClaimRandomAsync(string topic, string? previous, int count, CancellationToken token)
        => ClaimAsync(topic, "random", previous, count, token);

    private async Task<List<Message>> ClaimAsync(string topic, string mode, string? queue, int count, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var now = DateTime.Now;
        var result = await GetDb().ScriptEvaluateAsync(Poll, [Prefix(topic)],
            [now.Ticks, count, mode, queue ?? "", Guid.NewGuid().ToString("N"), Random.Shared.Next()]);
        var rows = (RedisResult[])result!;
        // 正常结果每条三个元素；单个元素表示下一条延迟消息的 Redis score。
        if (rows.Length == 1)
        {
            if (double.TryParse((string?)rows[0], System.Globalization.NumberStyles.Float,
                System.Globalization.CultureInfo.InvariantCulture, out var due))
                RememberDue(topic, (long)due);
            return [];
        }
        var messages = new List<Message>(rows.Length / 3);
        for (var i = 0; i < rows.Length; i += 3)
        {
            var message = JsonConvert.DeserializeObject<Message>((string)rows[i]!)!;
            message.Status = MessageStatus.Processing;
            message.LeaseId = (string?)rows[i + 1];
            message.ExecutableTime = now;
            if (int.TryParse((string?)rows[i + 2], out var retry)) message.RetryCount = retry;
            messages.Add(message);
        }
        return messages;
    }

    public async Task<List<string?>> PollAllQueuesAsync(string topic, CancellationToken cancellationToken = default)
    {
        var result = await GetDb().ScriptEvaluateAsync(Index +
            "migrate() return redis.call('ZRANGEBYSCORE', active, '-inf', ARGV[1])", [Prefix(topic)], [DateTime.Now.Ticks]);
        return ((RedisResult[])result!).Select(row => (string?)row is { Length: > 0 } q ? q : null).ToList();
    }

    // 比较所有权和状态切换在同一个脚本中完成。终态只刷新 TTL，不上传消息体。
    private const string Settle = Index + """
        local id, lease, status, due, ttl = ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5]
        local state, body = p .. 'state:' .. id, p .. 'msg:' .. id
        local owner = redis.call('HGET', state, 'lease') or ''
        if owner ~= lease or redis.call('EXISTS', body) == 0 then return 0 end
        if lease == '' and redis.call('ZSCORE', processing, id) then return 0 end
        local q = redis.call('HGET', state, 'queue') or ARGV[7]
        redis.call('ZREM', processing, id)
        redis.call('HSET', state, 'lease', '', 'status', status, 'retry', ARGV[6], 'queue', q)
        if status == '0' then
            redis.call('PERSIST', state)
            redis.call('PERSIST', body)
        else
            redis.call('PEXPIRE', state, ttl)
            redis.call('PEXPIRE', body, ttl)
        end
        if status == '0' then
            redis.call('ZADD', pending(q), due, id)
            refresh(q)
            if ARGV[8] ~= '' then redis.pcall('PUBLISH', ARGV[8], '1') end
        elseif lease == '' then
            redis.call('ZREM', pending(q), id)
            refresh(q)
        end
        return 1
        """;

    private Task<RedisResult> SettleAsync(Message message, MessageStatus status, DateTime due = default)
        => GetDb().ScriptEvaluateAsync(Settle, [Prefix(message.Topic)],
            [message.Id, message.LeaseId ?? "", (int)status, due.Ticks, Expiry, message.RetryCount, message.Queue ?? "", NotificationChannel(message.Topic)]);

    public Task AckMessageAsync(Message currentMessage, CancellationToken stoppingToken = default)
        => SettleAsync(currentMessage, MessageStatus.Success);

    public Task NackMessageAsync(Message message, CancellationToken cancellationToken = default)
        => SettleAsync(message, MessageStatus.Failed);

    public Task RequeueMessageAsync(Message currentMessage)
        => SettleAsync(currentMessage, MessageStatus.Waiting, DateTime.Now);

    public Task UpdateRetryInfoAsync(Message message, CancellationToken cancellationToken = default)
        => SettleAsync(message, MessageStatus.Waiting, message.ExecutableTime);

    public Task ResetMessageAsync(Message message, CancellationToken cancellationToken = default)
        => SettleAsync(message, MessageStatus.Waiting, DateTime.Now);

    public async Task<bool> RenewLeaseAsync(Message message, CancellationToken cancellationToken = default)
    {
        if (message.LeaseId == null) return false;
        const string renew = """
            if redis.call('HGET', KEYS[1] .. 'state:' .. ARGV[1], 'lease') ~= ARGV[2] then return 0 end
            redis.call('ZADD', KEYS[1] .. 'processing', ARGV[3], ARGV[1])
            return 1
            """;
        return (long)await GetDb().ScriptEvaluateAsync(renew, [Prefix(message.Topic)],
            [message.Id, message.LeaseId, DateTime.Now.Ticks]) == 1;
    }

    // 续租与成功回执只传递标识，返回命中项的序号，旧领取者不能修改新状态。
    private const string ApplyBatch = """
        local p, operation, now, ttl = KEYS[1], ARGV[1], ARGV[2], ARGV[3]
        local processing, accepted = p .. 'processing', {}
        for i = 4, #ARGV, 2 do
            local id, lease = ARGV[i], ARGV[i+1]
            local state = p .. 'state:' .. id
            if redis.call('HGET', state, 'lease') == lease and redis.call('ZSCORE', processing, id) then
                if operation == 'renew' then
                    redis.call('ZADD', processing, now, id)
                else
                    redis.call('ZREM', processing, id)
                    redis.call('HSET', state, 'lease', '', 'status', 2)
                    redis.call('PEXPIRE', state, ttl)
                    redis.call('PEXPIRE', p .. 'msg:' .. id, ttl)
                end
                table.insert(accepted, (i - 4) / 2)
            end
        end
        return accepted
        """;

    public async Task<HashSet<LeaseKey>> ApplyAsync(LeaseOperation operation, IReadOnlyList<Message> messages,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (messages.Count == 0) return [];
        var first = messages[0];
        if (messages.Any(m => string.IsNullOrEmpty(m.LeaseId) || m.Topic != first.Topic))
            throw new ArgumentException("回写必须包含相同主题和有效的领取标识", nameof(messages));
        if (operation is not (LeaseOperation.Ack or LeaseOperation.Renew))
        {
            if (messages.Count != 1) throw new ArgumentException("仅续租和 ACK 支持批量提交");
            var status = operation == LeaseOperation.Nack ? MessageStatus.Failed : MessageStatus.Waiting;
            var due = operation == LeaseOperation.Retry ? first.ExecutableTime : DateTime.Now;
            var applied = await SettleAsync(first, status, due);
            return (long)applied == 1 ? [new(first.Id, first.LeaseId!)] : [];
        }
        var args = new List<RedisValue> { operation == LeaseOperation.Renew ? "renew" : "ack", DateTime.Now.Ticks, Expiry };
        foreach (var m in messages) { args.Add(m.Id); args.Add(m.LeaseId); }
        var result = await GetDb().ScriptEvaluateAsync(ApplyBatch, [Prefix(first.Topic)], args.ToArray());
        var accepted = new HashSet<LeaseKey>();
        foreach (var index in (RedisResult[])result!)
        {
            var m = messages[(int)index];
            accepted.Add(new(m.Id, m.LeaseId!));
        }
        return accepted;
    }

    private const string ResetExpired = Index + """
        local ids = redis.call('ZRANGEBYSCORE', processing, '-inf', ARGV[1], 'LIMIT', 0, 100)
        for _, id in ipairs(ids) do
            local state, body = p .. 'state:' .. id, p .. 'msg:' .. id
            if redis.call('EXISTS', body) == 1 then
                local q = redis.call('HGET', state, 'queue')
                if not q then
                    local old = cjson.decode(redis.call('GET', body))
                    q = type(old.Queue) == 'string' and old.Queue or ''
                end
                redis.call('HSET', state, 'lease', '', 'status', 0, 'queue', q)
                redis.call('PERSIST', state)
                redis.call('PERSIST', body)
                redis.call('ZADD', pending(q), ARGV[2], id)
                refresh(q)
            else redis.call('DEL', state) end
            redis.call('ZREM', processing, id)
        end
        if #ids > 0 and ARGV[4] ~= '' then redis.pcall('PUBLISH', ARGV[4], '1') end
        return #ids
        """;

    public async Task ResetOutOfDateMessagesAsync(string topic, DateTime executeTime, CancellationToken cancellationToken = default)
    {
        do
        {
            cancellationToken.ThrowIfCancellationRequested();
        } while ((long)await GetDb().ScriptEvaluateAsync(ResetExpired, [Prefix(topic)],
            [executeTime.Ticks, DateTime.Now.Ticks, Expiry, NotificationChannel(topic)]) == 100);
    }

    // Redis 使用 TTL，无需节点参与定时清理。
    public Task<bool> TryAcquireCleanupLeaseAsync(TimeSpan duration, CancellationToken cancellationToken = default)
        => Task.FromResult(false);

    public Task ClearOldMessagesAsync(CancellationToken cancellationToken = default)
    {
        return Task.CompletedTask;
    }

    public Task InitTables(CancellationToken stoppingToken = default)
    {
        return Task.CompletedTask;
    }

    public Task<bool> TryAcquireResetLeaseAsync(TimeSpan duration, CancellationToken cancellationToken = default)
    {
        // SET NX 原子抢占，key 自带 TTL，到期自动释放租约
        return GetDb().StringSetAsync(ResetLeaseKey, NodeId, duration, When.NotExists);
    }

}
