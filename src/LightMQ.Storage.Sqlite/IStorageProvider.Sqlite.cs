using Dapper;
using LightMQ.Options;
using LightMQ.Transport;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;

namespace LightMQ.Storage.Sqlite;

public class SqliteStorageProvider : IStorageProvider, IMessageLeaseStorage, ILeaseBatchStorage
{
    /// <summary>
    /// 当前节点标识，用于租约记录
    /// </summary>
    private static readonly string NodeId = Guid.NewGuid().ToString("N");

    private readonly IOptions<LightMQOptions> _mqOptions;
    private readonly IOptions<SqliteOptions> _dbOptions;

    public SqliteStorageProvider(
        IOptions<LightMQOptions> mqOptions,
        IOptions<SqliteOptions> dbOptions
    )
    {
        _mqOptions = mqOptions;
        _dbOptions = dbOptions;
    }

    public async Task PublishNewMessageAsync(
        Message message,
        CancellationToken cancellationToken = default
    )
    {
        var sql =
            $"insert into {_mqOptions.Value.TableName} (Id,Topic,Data,CreateTime,Status,ExecutableTime,RetryCount,Header,Queue) values (@Id,@Topic,@Data,@CreateTime,@Status,@ExecutableTime,@RetryCount,@Header,@Queue)";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection
            .ExecuteAsync(
                sql,
                new
                {
                    message.Id,
                    message.Topic,
                    message.Data,
                    message.CreateTime,
                    message.Status,
                    message.ExecutableTime,
                    message.RetryCount,
                    message.Header,
                    message.Queue,
                }
            )
            .ConfigureAwait(false);
    }

    public async Task PublishNewMessageAsync(
        Message message,
        object transaction,
        CancellationToken cancellationToken = default
    )
    {
        var sql =
            $"insert into {_mqOptions.Value.TableName} (Id,Topic,Data,CreateTime,Status,ExecutableTime,RetryCount,Header,Queue) values (@Id,@Topic,@Data,@CreateTime,@Status,@ExecutableTime,@RetryCount,@Header,@Queue)";
        var dbTransaction = transaction as SqliteTransaction;
        var connection = dbTransaction!.Connection;
        await connection!
            .ExecuteAsync(
                sql,
                new
                {
                    message.Id,
                    message.Topic,
                    message.Data,
                    message.CreateTime,
                    message.Status,
                    message.ExecutableTime,
                    message.RetryCount,
                    Header = message.Header ?? string.Empty,
                    Queue = message.Queue ?? string.Empty,
                },
                dbTransaction
            )
            .ConfigureAwait(false);
    }

    public async Task ClearOldMessagesAsync(CancellationToken cancellationToken = default)
    {
        const int batchSize = 1000;
        var cutoff = DateTime.Now.Subtract(_mqOptions.Value.MessageExpireDuration);
        var sql = $"""
            DELETE FROM {_mqOptions.Value.TableName} WHERE ROWID IN (
                SELECT ROWID FROM {_mqOptions.Value.TableName}
                WHERE CreateTime <= @Cutoff AND Status IN (@Success, @Failed) LIMIT @BatchSize
            )
            """;
        var command = new CommandDefinition(sql, new
        {
            Cutoff = cutoff,
            Success = MessageStatus.Success,
            Failed = MessageStatus.Failed,
            BatchSize = batchSize,
        }, cancellationToken: cancellationToken);
        await using var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        while (await connection.ExecuteAsync(command) >= batchSize)
            await Task.Delay(50, cancellationToken);
    }

    public async Task NackMessageAsync(
        Message message,
        CancellationToken cancellationToken = default
    )
    {
        var sql = $"update {_mqOptions.Value.TableName} set Status=@Status,LeaseId=NULL where Id=@Id AND ((LeaseId=@LeaseId AND Status=1) OR (LeaseId IS NULL AND @LeaseId IS NULL))";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.ExecuteAsync(sql, new { Status = MessageStatus.Failed, message.Id, message.LeaseId });
    }

    public async Task ResetMessageAsync(
        Message message,
        CancellationToken cancellationToken = default
    )
    {
        var sql = $"update {_mqOptions.Value.TableName} set Status=@Status,LeaseId=NULL where Id=@Id AND ((LeaseId=@LeaseId AND Status=1) OR (LeaseId IS NULL AND @LeaseId IS NULL))";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.ExecuteAsync(sql, new { Status = MessageStatus.Waiting, message.Id, message.LeaseId });
    }

    public async Task UpdateRetryInfoAsync(
        Message message,
        CancellationToken cancellationToken = default
    )
    {
        var sql =
            $"update {_mqOptions.Value.TableName} set Status=@Status,ExecutableTime=@ExecutableTime,RetryCount=@RetryCount,LeaseId=NULL where Id=@Id AND ((LeaseId=@LeaseId AND Status=1) OR (LeaseId IS NULL AND @LeaseId IS NULL))";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.ExecuteAsync(
            sql,
            new
            {
                Status = MessageStatus.Waiting,
                message.ExecutableTime,
                message.RetryCount,
                message.Id,
                message.LeaseId,
            }
        );
    }

    public async Task ResetOutOfDateMessagesAsync(
        string topic,
        DateTime executeTime,
        CancellationToken cancellationToken = default
    )
    {
        var sql =
            $"update {_mqOptions.Value.TableName} set LeaseId=NULL, Status=@Status, ExecutableTime=@NowTime where ExecutableTime<=@ExecutableTime and Status=@StatusOrigin and Topic=@Topic";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.ExecuteAsync(
            sql,
            new
            {
                Status = MessageStatus.Waiting,
                NowTime = DateTime.Now,
                ExecutableTime = executeTime,
                StatusOrigin = MessageStatus.Processing,
                Topic = topic,
            }
        );
    }

    public async Task<Message?> PollNewMessageAsync(
        string topic,
        CancellationToken cancellationToken = default
    )
    {
        // 将一条消息的状态从Waiting改为Processing，并返回这条消息
        var sql =
            @$"
    UPDATE {_mqOptions.Value.TableName} 
    SET LeaseId = lower(hex(randomblob(16))), Status = @Status,ExecutableTime=@ExecutableTime
    WHERE ROWID = (
        SELECT MIN(ROWID) FROM {_mqOptions.Value.TableName} 
        WHERE Topic = @Topic 
        AND Status = @StatusOrigin 
        AND ExecutableTime <= @ExecutableTime 
    )
    RETURNING Id, Topic, Data, CreateTime, Status, ExecutableTime, RetryCount, Header, Queue, LeaseId";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        return await connection.QueryFirstOrDefaultAsync<Message>(
            sql,
            new
            {
                Status = MessageStatus.Processing,
                Topic = topic,
                StatusOrigin = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now,
            }
        );
    }

    public async Task<Message?> PollNewMessageAsync(
        string topic,
        string queue,
        CancellationToken cancellationToken = default
    )
    {
        // 将一条消息的状态从Waiting改为Processing，并返回这条消息
        var sql =
            @$"
    UPDATE {_mqOptions.Value.TableName} 
    SET LeaseId = lower(hex(randomblob(16))), Status = @Status,ExecutableTime=@ExecutableTime
    WHERE ROWID = (
        SELECT MIN(ROWID) FROM {_mqOptions.Value.TableName} 
        WHERE Topic = @Topic 
        AND Status = @StatusOrigin 
        AND ExecutableTime <= @ExecutableTime 
        AND Queue IS @Queue
    )
    RETURNING Id, Topic, Data, CreateTime, Status, ExecutableTime, RetryCount, Header, Queue, LeaseId";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        return await connection.QueryFirstOrDefaultAsync<Message>(
            sql,
            new
            {
                Status = MessageStatus.Processing,
                Topic = topic,
                StatusOrigin = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now,
                Queue = queue,
            }
        );
    }

    public async Task<List<Message>> PollNewMessagesAsync(
        string topic,
        int count,
        CancellationToken cancellationToken = default
    )
    {
        // 批量将最多 count 条消息的状态从 Waiting 改为 Processing，并返回这些消息
        var sql =
            @$"
UPDATE {_mqOptions.Value.TableName}
SET LeaseId = lower(hex(randomblob(16))), Status = @Status, ExecutableTime = @ExecutableTime
WHERE Id IN (
    SELECT Id FROM {_mqOptions.Value.TableName}
    WHERE Topic = @Topic
    AND Status = @StatusOrigin
    AND ExecutableTime <= @ExecutableTime
    ORDER BY ROWID
    LIMIT @Count
)
RETURNING Id, Topic, Data, CreateTime, Status, ExecutableTime, RetryCount, Header, Queue, LeaseId";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        var messages = await connection.QueryAsync<Message>(
            sql,
            new
            {
                Status = MessageStatus.Processing,
                Topic = topic,
                StatusOrigin = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now,
                Count = count,
            }
        );
        return messages.ToList();
    }

    public async Task<List<Message>> PollNewMessagesAsync(
        string topic,
        string? queue,
        int count,
        CancellationToken cancellationToken = default
    )
    {
        // 批量将指定队列中最多 count 条消息的状态从 Waiting 改为 Processing，并返回这些消息
        var sql =
            @$"
UPDATE {_mqOptions.Value.TableName}
SET LeaseId = lower(hex(randomblob(16))), Status = @Status, ExecutableTime = @ExecutableTime
WHERE Id IN (
    SELECT Id FROM {_mqOptions.Value.TableName}
    WHERE Topic = @Topic
    AND Status = @StatusOrigin
    AND ExecutableTime <= @ExecutableTime
    AND Queue IS @Queue
    ORDER BY ROWID
    LIMIT @Count
)
RETURNING Id, Topic, Data, CreateTime, Status, ExecutableTime, RetryCount, Header, Queue, LeaseId";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        var messages = await connection.QueryAsync<Message>(
            sql,
            new
            {
                Status = MessageStatus.Processing,
                Topic = topic,
                StatusOrigin = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now,
                Queue = queue,
                Count = count,
            }
        );
        return messages.ToList();
    }

    public async Task<List<string?>> PollAllQueuesAsync(
        string topic,
        CancellationToken cancellationToken = default
    )
    {
        var sql =
            @$"SELECT Queue
FROM {_mqOptions.Value.TableName}
where Topic=@Topic and Status=@StatusOrigin 
 and ExecutableTime<=@ExecutableTime
GROUP BY Queue;";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await connection.OpenAsync();
        await using var _ = connection.ConfigureAwait(false);
        var queues = await connection.QueryAsync<string?>(
            sql,
            new
            {
                Topic = topic,
                StatusOrigin = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now,
            }
        );
        return queues.ToList();
    }

    public async Task AckMessageAsync(
        Message currentMessage,
        CancellationToken stoppingToken = default
    )
    {
        var sql = $"update {_mqOptions.Value.TableName} set Status=@Status,LeaseId=NULL where Id=@Id AND ((LeaseId=@LeaseId AND Status=1) OR (LeaseId IS NULL AND @LeaseId IS NULL))";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.ExecuteAsync(
            sql,
            new { Status = MessageStatus.Success, currentMessage.Id, currentMessage.LeaseId }
        );
    }

    public async Task InitTables(CancellationToken stoppingToken = default)
    {
        var sql = $"""
                   PRAGMA journal_mode=WAL;
                   CREATE TABLE IF NOT EXISTS {_mqOptions.Value.TableName} (
                       Id TEXT PRIMARY KEY,
                       Topic TEXT NOT NULL,
                       Data TEXT NOT NULL,
                       CreateTime DATETIME NOT NULL,
                       Status INTEGER NOT NULL,
                       ExecutableTime DATETIME NOT NULL,
                       RetryCount INTEGER NOT NULL,
                       Header TEXT,
                       Queue TEXT
                   );
                   CREATE INDEX IF NOT EXISTS IX_{_mqOptions.Value.TableName}_Topic_Status_ExecutableTime
                       ON {_mqOptions.Value.TableName}(Topic, Status, ExecutableTime);
                   CREATE TABLE IF NOT EXISTS {_mqOptions.Value.TableName}_lease (
                       LeaseKey TEXT PRIMARY KEY,
                       Owner TEXT NOT NULL,
                       ExpireTime DATETIME NOT NULL
                   );
                   INSERT OR IGNORE INTO {_mqOptions.Value.TableName}_lease(LeaseKey,Owner,ExpireTime) VALUES('reset','','1900-01-01'),('cleanup','','1900-01-01');
                   """;
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.OpenAsync(stoppingToken);
        await connection.ExecuteAsync(sql);
        using var transaction = connection.BeginTransaction(deferred: false);
        var columns = await connection.QueryAsync<string>($"SELECT name FROM pragma_table_info('{_mqOptions.Value.TableName}')", transaction: transaction);
        if (!columns.Contains("LeaseId", StringComparer.OrdinalIgnoreCase))
            await connection.ExecuteAsync($"ALTER TABLE {_mqOptions.Value.TableName} ADD COLUMN LeaseId TEXT", transaction: transaction);
        transaction.Commit();
    }

    public Task<bool> TryAcquireResetLeaseAsync(TimeSpan duration, CancellationToken cancellationToken = default)
        => TryAcquireLeaseAsync("reset", duration, cancellationToken);

    public Task<bool> TryAcquireCleanupLeaseAsync(TimeSpan duration, CancellationToken cancellationToken = default)
        => TryAcquireLeaseAsync("cleanup", duration, cancellationToken);

    private async Task<bool> TryAcquireLeaseAsync(string key, TimeSpan duration, CancellationToken cancellationToken)
    {
        // 原子更新租约：只有租约已过期或未被持有时才更新成功（受影响行数为1）
        var sql =
            $"update {_mqOptions.Value.TableName}_lease set Owner=@Owner,ExpireTime=@ExpireTime where LeaseKey=@LeaseKey and ExpireTime<=@Now";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        var count = await connection.ExecuteAsync(
            sql,
            new
            {
                Owner = NodeId,
                ExpireTime = DateTime.Now.Add(duration),
                LeaseKey = key,
                Now = DateTime.Now,
            }
        );
        return count > 0;
    }

    public async Task PublishNewMessagesAsync(List<Message> messages)
    {
        var sql =
            $"insert into {_mqOptions.Value.TableName} (Id,Topic,Data,CreateTime,Status,ExecutableTime,RetryCount,Header,Queue) values (@Id,@Topic,@Data,@CreateTime,@Status,@ExecutableTime,@RetryCount,@Header,@Queue)";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        connection.Open();
        await using var transaction = connection.BeginTransaction();
        await connection.ExecuteAsync(sql, messages, transaction);
        await transaction.CommitAsync();
    }

    public Task PublishNewMessagesAsync(List<Message> messages, object transaction)
    {
        var sql =
            $"insert into {_mqOptions.Value.TableName} (Id,Topic,Data,CreateTime,Status,ExecutableTime,RetryCount,Header,Queue) values (@Id,@Topic,@Data,@CreateTime,@Status,@ExecutableTime,@RetryCount,@Header,@Queue)";
        var dbTransaction = transaction as SqliteTransaction;
        var connection = dbTransaction!.Connection;
        return connection!.ExecuteAsync(sql, messages, dbTransaction);
    }

    public async Task RequeueMessageAsync(Message currentMessage)
    {
        // 将一条消息的状态改为Waiting
        var sql =
            @$"
    UPDATE {_mqOptions.Value.TableName} 
    SET LeaseId=NULL,Status = @Status,ExecutableTime=@ExecutableTime
    WHERE Id=@Id AND ((LeaseId=@LeaseId AND Status=1) OR (LeaseId IS NULL AND @LeaseId IS NULL))";
        var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await using var _ = connection.ConfigureAwait(false);
        await connection.ExecuteAsync(
            sql,
            new
            {
                currentMessage.Id,
                currentMessage.LeaseId,
                Status = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now,
            }
        );
    }

    public async Task<bool> RenewLeaseAsync(Message message, CancellationToken cancellationToken = default)
    {
        if (message.LeaseId == null) return false;
        await using var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        var sql = $"UPDATE {_mqOptions.Value.TableName} SET ExecutableTime=@Now WHERE Id=@Id AND LeaseId=@LeaseId AND Status=@Processing";
        return await connection.ExecuteAsync(new CommandDefinition(sql, new
        {
            message.Id, message.LeaseId, Now = DateTime.Now, Processing = MessageStatus.Processing,
        }, cancellationToken: cancellationToken)) == 1;
    }

    public async Task<HashSet<LeaseKey>> ApplyAsync(LeaseOperation operation, IReadOnlyList<Message> messages,
        CancellationToken cancellationToken = default)
    {
        var accepted = new HashSet<LeaseKey>();
        if (messages.Count == 0) return accepted;
        if (operation == LeaseOperation.Retry && messages.Count != 1)
            throw new ArgumentException("重试按单条消息更新", nameof(messages));
        var set = operation switch
        {
            LeaseOperation.Renew => "ExecutableTime=@Now",
            LeaseOperation.Ack => "Status=2, LeaseId=NULL",
            LeaseOperation.Nack => "Status=3, LeaseId=NULL",
            LeaseOperation.Retry => "Status=0, LeaseId=NULL, ExecutableTime=@Due, RetryCount=@Retry",
            LeaseOperation.Requeue or LeaseOperation.Reset => "Status=0, LeaseId=NULL, ExecutableTime=@Now",
            _ => throw new ArgumentOutOfRangeException(nameof(operation)),
        };
        await using var connection = new SqliteConnection(_dbOptions.Value.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        // 同一 Id 的新旧租约分开核验，避免 RETURNING Id 错配。
        using var tx = connection.BeginTransaction(deferred: false);
        var batches = messages.GroupBy(m => m.Id).SelectMany(g => g.Select((m, i) => (m, i)))
            .GroupBy(x => x.i).SelectMany(g => g.Select(x => x.m).Chunk(400));
        foreach (var part in batches)
        {
            var args = new DynamicParameters(new { Now = DateTime.Now, Due = messages[0].ExecutableTime, Retry = messages[0].RetryCount });
            var pairs = string.Join(",", part.Select((m, i) =>
            {
                args.Add($"Id{i}", m.Id, System.Data.DbType.String);
                args.Add($"Lease{i}", m.LeaseId, System.Data.DbType.String);
                return $"(@Id{i},@Lease{i})";
            }));
            var sql = $"""
                WITH input(Id,LeaseId) AS (VALUES {pairs})
                UPDATE {_mqOptions.Value.TableName} SET {set}
                WHERE Status=1 AND (Id,LeaseId) IN (SELECT Id,LeaseId FROM input)
                RETURNING Id
                """;
            var command = new CommandDefinition(sql, args, tx, cancellationToken: cancellationToken);
            // 同一 Id 可能同时有过期和有效回执，逐批保证 Id 唯一。
            var byId = part.ToDictionary(m => m.Id, m => m.LeaseId!);
            foreach (var id in await connection.QueryAsync<string>(command)) accepted.Add(new(id, byId[id]));
        }
        tx.Commit();
        return accepted;
    }
}
