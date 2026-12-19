using LightMQ.Options;
using LightMQ.Transport;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;
using MongoDB.Driver;

namespace LightMQ.Storage.MongoDB;

public class MongoStorageProvider : IStorageProvider, IMessageLeaseStorage, ILeaseBatchStorage
{
    private IMongoClient? _mongoClient;
    private object locker = new();
    private readonly IOptions<LightMQOptions> _mqOptions;
    private readonly IOptions<MongoDBOptions> _mongoOptions;

    /// <summary>
    /// 当前节点标识，用于租约记录
    /// </summary>
    private static readonly string NodeId = Guid.NewGuid().ToString("N");

    public MongoStorageProvider(
        IOptions<LightMQOptions> mqOptions,
        IOptions<MongoDBOptions> mongoOptions
    )
    {
        _mqOptions = mqOptions;
        _mongoOptions = mongoOptions;
    }

    private IMongoClient GetMongoClient()
    {
        if (_mongoClient == null)
        {
            lock (locker)
            {
                _mongoClient = new MongoClient(_mongoOptions.Value.ConnectionString);
            }
        }
        return _mongoClient;
    }

    public Task PublishNewMessageAsync(
        Message message,
        CancellationToken cancellationToken = default
    )
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .InsertOneAsync(message, cancellationToken: cancellationToken);
    }

    public async Task PublishNewMessageAsync(
        Message message,
        object transaction,
        CancellationToken cancellationToken = default
    )
    {
        var client = transaction as IClientSessionHandle;
        await client!
            .Client.GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .InsertOneAsync(message, cancellationToken: cancellationToken);
    }

    public async Task ClearOldMessagesAsync(CancellationToken cancellationToken = default)
    {
        const int batchSize = 1000;
        var cutoff = DateTime.Now.Subtract(_mqOptions.Value.MessageExpireDuration);
        var collection = GetMongoClient().GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName);
        var filter = Builders<Message>.Filter;
        var expired = filter.Lte(it => it.CreateTime, cutoff)
            & filter.In(it => it.Status, new[] { MessageStatus.Success, MessageStatus.Failed });
        while (true)
        {
            var ids = await collection.Find(expired).Limit(batchSize).Project(it => it.Id)
                .ToListAsync(cancellationToken);
            if (ids.Count == 0)
                break;
            await collection.DeleteManyAsync(expired & filter.In(it => it.Id, ids), cancellationToken);
            if (ids.Count < batchSize)
                break;
            await Task.Delay(50, cancellationToken);
        }
    }

    public Task NackMessageAsync(Message message, CancellationToken cancellationToken = default)
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .UpdateOneAsync(
                it => it.Id == message.Id && it.LeaseId == message.LeaseId && (message.LeaseId == null || it.Status == MessageStatus.Processing),
                Builders<Message>.Update.Set(it => it.Status, MessageStatus.Failed).Unset(it => it.LeaseId),
                cancellationToken: cancellationToken
            );
    }

    public Task ResetMessageAsync(Message message, CancellationToken cancellationToken = default)
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .UpdateOneAsync(
                it => it.Id == message.Id && it.LeaseId == message.LeaseId && (message.LeaseId == null || it.Status == MessageStatus.Processing),
                Builders<Message>.Update.Set(it => it.Status, MessageStatus.Waiting).Unset(it => it.LeaseId),
                cancellationToken: cancellationToken
            );
    }

    public Task UpdateRetryInfoAsync(Message message, CancellationToken cancellationToken = default)
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .UpdateOneAsync(
                it => it.Id == message.Id && it.LeaseId == message.LeaseId && (message.LeaseId == null || it.Status == MessageStatus.Processing),
                Builders<Message>
                    .Update.Set(it => it.RetryCount, message.RetryCount)
                    .Set(it => it.ExecutableTime, message.ExecutableTime)
                    .Set(it => it.Status, MessageStatus.Waiting).Unset(it => it.LeaseId),
                cancellationToken: cancellationToken
            );
    }

    public Task ResetOutOfDateMessagesAsync(
        string topic,
        DateTime executeTime,
        CancellationToken cancellationToken = default
    )
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .UpdateManyAsync(
                it =>
                    it.ExecutableTime <= executeTime
                    && it.Status == MessageStatus.Processing
                    && it.Topic == topic,
                Builders<Message>
                    .Update.Set(it => it.Status, MessageStatus.Waiting).Unset(it => it.LeaseId)
                    .Set(it => it.ExecutableTime, DateTime.Now),
                cancellationToken: cancellationToken
            );
    }

    public Task<Message?> PollNewMessageAsync(
        string topic,
        CancellationToken cancellationToken = default
    )
    {
#pragma warning disable CS8619 // Nullability of reference types in value doesn't match target type.
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .FindOneAndUpdateAsync(
                it =>
                    it.Topic == topic
                    && it.Status == MessageStatus.Waiting
                    && it.ExecutableTime <= DateTime.Now,
                Builders<Message>.Update.Set(it => it.Status, MessageStatus.Processing)
                    .Set(it => it.ExecutableTime, DateTime.Now)
                    .Set(it => it.LeaseId, Guid.NewGuid().ToString("N")),
                new FindOneAndUpdateOptions<Message> { ReturnDocument = ReturnDocument.After },
                cancellationToken: cancellationToken
            );
#pragma warning restore CS8619 // Nullability of reference types in value doesn't match target type.
    }

    public Task<Message?> PollNewMessageAsync(
        string topic,
        string? queue,
        CancellationToken cancellationToken = default
    )
    {
#pragma warning disable CS8619 // Nullability of reference types in value doesn't match target type.
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .FindOneAndUpdateAsync(
                it =>
                    it.Topic == topic
                    && it.Status == MessageStatus.Waiting
                    && it.ExecutableTime <= DateTime.Now
                    && it.Queue == queue,
                Builders<Message>.Update.Set(it => it.Status, MessageStatus.Processing)
                    .Set(it => it.ExecutableTime, DateTime.Now)
                    .Set(it => it.LeaseId, Guid.NewGuid().ToString("N")),
                new FindOneAndUpdateOptions<Message> { ReturnDocument = ReturnDocument.After },
                cancellationToken: cancellationToken
            );
#pragma warning restore CS8619 // Nullability of reference types in value doesn't match target type.
    }

    public Task<List<Message>> PollNewMessagesAsync(string topic, int count, CancellationToken cancellationToken = default)
        => ClaimBatchAsync(topic, null, false, count, cancellationToken);

    public Task<List<Message>> PollNewMessagesAsync(string topic, string? queue, int count, CancellationToken cancellationToken = default)
        => ClaimBatchAsync(topic, queue, true, count, cancellationToken);

    private async Task<List<Message>> ClaimBatchAsync(string topic, string? queue, bool specified, int count, CancellationToken token)
    {
        if (count <= 0) return [];
        if (count == 1)
        {
            var one = specified ? await PollNewMessageAsync(topic, queue, token) : await PollNewMessageAsync(topic, token);
            return one == null ? [] : [one];
        }
        var collection = GetMongoClient().GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName);
        var f = Builders<Message>.Filter;
        var ready = f.Eq(m => m.Topic, topic) & f.Eq(m => m.Status, MessageStatus.Waiting)
            & f.Lte(m => m.ExecutableTime, DateTime.Now);
        if (specified) ready &= f.Eq(m => m.Queue, queue);
        // 相同候选集被其他节点抢先领取时，仅回读本次实际获得的消息。
        for (var attempt = 0; attempt < 3; attempt++)
        {
            var ids = await collection.Find(ready).Limit(count).Project(m => m.Id).ToListAsync(token);
            if (ids.Count == 0) return [];
            var batch = Guid.NewGuid().ToString("N");
            var candidates = f.In(m => m.Id, ids);
            var changed = await collection.UpdateManyAsync(ready & candidates,
                Builders<Message>.Update.Set(m => m.Status, MessageStatus.Processing)
                    .Set(m => m.ExecutableTime, DateTime.Now).Set(m => m.LeaseId, batch), cancellationToken: token);
            if (changed.MatchedCount > 0)
                return await collection.Find(candidates & f.Eq(m => m.LeaseId, batch)
                    & f.Eq(m => m.Status, MessageStatus.Processing)).ToListAsync(CancellationToken.None);
        }
        return [];
    }

    public async Task<List<string?>> PollAllQueuesAsync(
        string topic,
        CancellationToken cancellationToken = default
    )
    {
        var collection = GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName);

        var result = await collection
            .Aggregate()
            .Match(m =>
                m.Topic == topic
                && m.Status == MessageStatus.Waiting
                && m.ExecutableTime <= DateTime.Now
            ) // 过滤条件：Topic 等于传入的 topic
            .Group(
                new BsonDocument
                {
                    { "_id", "$Queue" }, // 根据 Queue 字段进行分组
                    { "Queue", new BsonDocument("$first", "$Queue") }, // 获取每个 Queue 的第一个值
                }
            )
            .Project(
                new BsonDocument
                {
                    { "Queue", "$Queue" }, // 只返回 Queue 字段
                }
            )
            .ToListAsync(cancellationToken);

        // 提取 Queue 字段并转换为 List<string>
        return result
            .Select(r =>
            {
                if (r["Queue"].IsString)
                    return r["Queue"].AsString;
                return null;
            })
            .ToList();
    }

    public Task AckMessageAsync(Message currentMessage, CancellationToken stoppingToken = default)
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .UpdateOneAsync(
                it => it.Id == currentMessage.Id && it.LeaseId == currentMessage.LeaseId && (currentMessage.LeaseId == null || it.Status == MessageStatus.Processing),
                Builders<Message>.Update.Set(it => it.Status, MessageStatus.Success).Unset(it => it.LeaseId),
                cancellationToken: stoppingToken
            );
    }

    public async Task InitTables(CancellationToken stoppingToken = default)
    {
        var db = GetMongoClient().GetDatabase(_mongoOptions.Value.DatabaseName);
        var names = (
            await db.ListCollectionNamesAsync(cancellationToken: stoppingToken)
                .ConfigureAwait(false)
        ).ToList();
        var leaseCollectionName = $"{_mqOptions.Value.TableName}_lease";

        if (names.All(n => n != _mqOptions.Value.TableName))
            await db.CreateCollectionAsync(
                    _mqOptions.Value.TableName,
                    cancellationToken: stoppingToken
                )
                .ConfigureAwait(false);

        // 消息领取/超时重置都依赖 (Topic, Status, ExecutableTime) 过滤，建复合索引避免全集合扫描
        var collection = db.GetCollection<Message>(_mqOptions.Value.TableName);
        await collection.Indexes
            .CreateOneAsync(
                new CreateIndexModel<Message>(
                    Builders<Message>
                        .IndexKeys.Ascending(it => it.Topic)
                        .Ascending(it => it.Status)
                        .Ascending(it => it.ExecutableTime)
                ),
                cancellationToken: stoppingToken
            )
            .ConfigureAwait(false);

        // 租约集合：用于"重置超时消息"的主节点选举
        if (names.All(n => n != leaseCollectionName))
            await db.CreateCollectionAsync(
                    leaseCollectionName,
                    cancellationToken: stoppingToken
                )
                .ConfigureAwait(false);
        var leaseCollection = db.GetCollection<ResetLease>(leaseCollectionName);
        foreach (var key in new[] { "reset", "cleanup" })
        {
            // 新节点启动时不能覆盖已持有的租约。
            await leaseCollection.UpdateOneAsync(
                it => it.LeaseKey == key,
                Builders<ResetLease>.Update.SetOnInsert(it => it.Owner, string.Empty)
                    .SetOnInsert(it => it.ExpireTime, DateTime.UnixEpoch),
                new UpdateOptions { IsUpsert = true }, stoppingToken);
        }
    }

    public Task<bool> TryAcquireResetLeaseAsync(TimeSpan duration, CancellationToken cancellationToken = default)
        => TryAcquireLeaseAsync("reset", duration, cancellationToken);

    public Task<bool> TryAcquireCleanupLeaseAsync(TimeSpan duration, CancellationToken cancellationToken = default)
        => TryAcquireLeaseAsync("cleanup", duration, cancellationToken);

    private async Task<bool> TryAcquireLeaseAsync(string key, TimeSpan duration, CancellationToken cancellationToken)
    {
        // 原子抢占租约：只有租约已过期时才更新成功（匹配到1条文档）
        var leaseCollection = GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<ResetLease>($"{_mqOptions.Value.TableName}_lease");

        var result = await leaseCollection
            .UpdateOneAsync(
                Builders<ResetLease>.Filter.Eq(it => it.LeaseKey, key)
                    & Builders<ResetLease>.Filter.Lte(it => it.ExpireTime, DateTime.Now),
                Builders<ResetLease>
                    .Update.Set(it => it.Owner, NodeId)
                    .Set(it => it.ExpireTime, DateTime.Now.Add(duration)),
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);

        return result.ModifiedCount > 0;
    }

    /// <summary>
    /// 分布式租约文档，用于"重置超时消息"的主节点选举
    /// </summary>
    private class ResetLease
    {
        [BsonId]
        public string LeaseKey { get; set; } = default!;

        public string Owner { get; set; } = default!;

        public DateTime ExpireTime { get; set; }
    }

    public Task PublishNewMessagesAsync(List<Message> messages)
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .InsertManyAsync(messages);
    }

    public Task PublishNewMessagesAsync(List<Message> messages, object transaction)
    {
        var client = transaction as IClientSessionHandle;
        return client!
            .Client.GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .InsertManyAsync(messages);
    }

    public Task RequeueMessageAsync(Message currentMessage)
    {
        return GetMongoClient()
            .GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName)
            .UpdateOneAsync(
                it => it.Id == currentMessage.Id && it.LeaseId == currentMessage.LeaseId && (currentMessage.LeaseId == null || it.Status == MessageStatus.Processing),
                Builders<Message>.Update.Set(it => it.Status, MessageStatus.Waiting).Unset(it => it.LeaseId)
                    .Set(it=>it.ExecutableTime,DateTime.Now)
            );
    }

    public async Task<bool> RenewLeaseAsync(Message message, CancellationToken cancellationToken = default)
    {
        if (message.LeaseId == null) return false;
        var result = await GetMongoClient().GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName).UpdateOneAsync(
                it => it.Id == message.Id && it.LeaseId == message.LeaseId && it.Status == MessageStatus.Processing,
                Builders<Message>.Update.Set(it => it.ExecutableTime, DateTime.Now),
                cancellationToken: cancellationToken);
        return result.MatchedCount == 1;
    }

    public async Task<HashSet<LeaseKey>> ApplyAsync(LeaseOperation operation, IReadOnlyList<Message> messages,
        CancellationToken cancellationToken = default)
    {
        if (messages.Count == 0) return [];
        var collection = GetMongoClient().GetDatabase(_mongoOptions.Value.DatabaseName)
            .GetCollection<Message>(_mqOptions.Value.TableName);
        var f = Builders<Message>.Filter;
        var update = Builders<Message>.Update;
        var now = DateTime.Now;
        var writes = messages.Select(m =>
        {
            if (m.LeaseId == null) throw new ArgumentException("缺少 LeaseId", nameof(messages));
            var owned = f.Eq(x => x.Id, m.Id) & f.Eq(x => x.LeaseId, m.LeaseId) & f.Eq(x => x.Status, MessageStatus.Processing);
            var release = update.Unset(x => x.LeaseId).Set(x => x.LastSettledLeaseId, m.LeaseId);
            var change = operation switch
            {
                LeaseOperation.Renew => update.Set(x => x.ExecutableTime, now),
                LeaseOperation.Ack => release.Set(x => x.Status, MessageStatus.Success),
                LeaseOperation.Nack => release.Set(x => x.Status, MessageStatus.Failed),
                LeaseOperation.Retry => release.Set(x => x.Status, MessageStatus.Waiting)
                    .Set(x => x.RetryCount, m.RetryCount).Set(x => x.ExecutableTime, m.ExecutableTime),
                LeaseOperation.Requeue or LeaseOperation.Reset => release.Set(x => x.Status, MessageStatus.Waiting).Set(x => x.ExecutableTime, now),
                _ => throw new ArgumentOutOfRangeException(nameof(operation)),
            };
            return new UpdateOneModel<Message>(owned, change);
        }).ToArray();
        var result = await collection.BulkWriteAsync(writes, new BulkWriteOptions { IsOrdered = false }, cancellationToken);
        if (result.MatchedCount == messages.Count)
            return messages.Select(m => new LeaseKey(m.Id, m.LeaseId!)).ToHashSet();
        if (result.MatchedCount == 0) return [];
        // 部分命中时按领取标识回读，避免把整个批次都判为失效。
        var rows = await collection.Find(f.In(m => m.Id, messages.Select(m => m.Id)))
            .Project(m => new { m.Id, m.LeaseId, m.LastSettledLeaseId }).ToListAsync(cancellationToken);
        var matches = rows.Select(m => new LeaseKey(m.Id,
            (operation == LeaseOperation.Renew ? m.LeaseId : m.LastSettledLeaseId) ?? "")).ToHashSet();
        matches.IntersectWith(messages.Select(m => new LeaseKey(m.Id, m.LeaseId!)));
        return matches;
    }
}
