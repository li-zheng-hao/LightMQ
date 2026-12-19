using LightMQ.Storage;
using LightMQ.Options;
using LightMQ.Storage.Sqlite;
using LightMQ.Transport;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;

namespace LightMQ.IntegrationTest;

public class SqliteProviderTests : IAsyncLifetime
{
    private readonly SqliteStorageProvider _sqliteStorageProvider;
    private readonly IOptions<SqliteOptions> _sqliteOptions;
    private readonly IOptions<LightMQOptions> _options;
    private readonly SqliteConnection _connection;

    public SqliteProviderTests()
    {
        _options = Microsoft.Extensions.Options.Options.Create(new LightMQOptions());
        _sqliteOptions = Microsoft.Extensions.Options.Options.Create(
            new SqliteOptions() { ConnectionString = "Data Source=LightMQ_IntegrationTest.db" }
        );
        _sqliteStorageProvider = new SqliteStorageProvider(_options, _sqliteOptions);
        _connection = new SqliteConnection(_sqliteOptions.Value.ConnectionString);
        _connection.Open();
    }

    public Task InitializeAsync()
    {
        return _sqliteStorageProvider.InitTables(CancellationToken.None);
    }

    public async Task DisposeAsync()
    {
        try
        {
            var cmd = _connection.CreateCommand();
            cmd.CommandText = $"DELETE FROM {_options.Value.TableName}";
            await cmd.ExecuteNonQueryAsync();
        }
        catch (Exception)
        {
            // Ignore errors during cleanup
        }
        finally
        {
            try
            {
                await _connection.CloseAsync();
                await _connection.DisposeAsync();
            }
            catch (Exception)
            {
                // Ignore errors during connection disposal
            }

            // Wait a bit for the file to be released, then try to delete it
            await Task.Delay(100);
            try
            {
                if (File.Exists("LightMQ_IntegrationTest.db"))
                {
                    File.Delete("LightMQ_IntegrationTest.db");
                }
            }
            catch (Exception)
            {
                // Ignore file deletion errors - the file might still be locked
                // The OS will clean it up eventually
            }
        }
    }

    [Fact]
    public async Task BatchApply_ShouldOnlyRenewAndAckCurrentLeases()
    {
        var db = _sqliteStorageProvider;
        var now = DateTime.Now;
        await db.PublishNewMessagesAsync(Enumerable.Range(1, 5).Select(i => new Message
        {
            Id = Guid.NewGuid().ToString(), Topic = "mixed", CreateTime = now,
            ExecutableTime = now.AddMinutes(-1), Data = i.ToString(),
        }).ToList());
        var claimed = await db.PollNewMessagesAsync("mixed", 5);
        Assert.Equal(5, claimed.Count);
        var stale = claimed[0];
        await db.RequeueMessageAsync(stale);
        var next = Assert.Single(await db.PollNewMessagesAsync("mixed", 1));
        var renewed = await db.ApplyAsync(LeaseOperation.Renew, claimed);
        Assert.Equal(4, renewed.Count);
        Assert.DoesNotContain(new LeaseKey(stale.Id, stale.LeaseId!), renewed);
        var confirmed = await db.ApplyAsync(LeaseOperation.Ack, claimed);
        Assert.True(confirmed.SetEquals(renewed));
        Assert.Empty(await db.ApplyAsync(LeaseOperation.Ack, claimed));
        Assert.True(await db.RenewLeaseAsync(next));
        next.RetryCount = 1;
        next.ExecutableTime = now.AddMinutes(2);
        Assert.Single(await db.ApplyAsync(LeaseOperation.Retry, [next]));
        Assert.Empty(await db.PollNewMessagesAsync("mixed", 5));
    }

    [Fact]
    public async Task ExpiredOwner_CannotRenewOrSettleAfterReclaim()
    {
        var db = _sqliteStorageProvider;
        var msg = new Message { Id = Guid.NewGuid().ToString(), Topic = "owned", Data = "json",
            CreateTime = DateTime.Now, ExecutableTime = DateTime.Now.AddMinutes(-1), Queue = "q" };
        await db.PublishNewMessageAsync(msg);
        var old = Assert.Single(await db.PollNewMessagesAsync(msg.Topic, "q", 5));
        Assert.NotNull(old.LeaseId);
        Assert.True(await db.RenewLeaseAsync(old));
        await db.ResetOutOfDateMessagesAsync(msg.Topic, DateTime.Now.AddMinutes(1));
        var current = await db.PollNewMessageAsync(msg.Topic);
        Assert.NotNull(current);
        Assert.NotEqual(old.LeaseId, current.LeaseId);
        Assert.False(await db.RenewLeaseAsync(old));
        await db.AckMessageAsync(old);
        await db.NackMessageAsync(old);
        await db.RequeueMessageAsync(old);
        await db.UpdateRetryInfoAsync(old);
        await db.ResetMessageAsync(old);
        await db.ResetMessageAsync(msg);
        Assert.True(await db.RenewLeaseAsync(current));
        await db.RequeueMessageAsync(current);
        var last = Assert.Single(await db.PollNewMessagesAsync(msg.Topic, 1));
        await db.AckMessageAsync(last);
        Assert.False(await db.RenewLeaseAsync(last));
    }

    [Fact]
    public async Task PublishNewMessageAsync_ShouldInsertMessageIntoDatabase()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "TestTopic",
            Data = "TestData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now,
            RetryCount = 0,
            Header = "TestHeader",
            Queue = "TestQueue",
        };

        // Act
        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Assert
        var cmd = _connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM {_options.Value.TableName} WHERE Id = @Id";
        cmd.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var count = (long)await cmd.ExecuteScalarAsync();
        Assert.Equal(1, count);
    }

    [Fact]
    public async Task CleanupLease_ShouldExcludeSecondNode_EvenAfterInit()
    {
        var options = Microsoft.Extensions.Options.Options.Create(new SqliteOptions
        {
            ConnectionString = $"Data Source={Guid.NewGuid():N};Mode=Memory;Cache=Shared;Pooling=False",
        });
        await using var keepAlive = new SqliteConnection(options.Value.ConnectionString);
        await keepAlive.OpenAsync();
        var first = new SqliteStorageProvider(_options, options);
        var second = new SqliteStorageProvider(_options, options);
        var duration = TimeSpan.FromMinutes(1);
        await first.InitTables(default);
        Assert.True(await first.TryAcquireCleanupLeaseAsync(duration));
        await second.InitTables(default);
        Assert.False(await second.TryAcquireCleanupLeaseAsync(duration));
        Assert.True(await second.TryAcquireResetLeaseAsync(duration));
    }

    [Fact]
    public async Task Cleanup_ShouldDrainMultipleBatches_AndKeepActiveAndRecentMessages()
    {
        await using var cmd = _connection.CreateCommand();
        cmd.CommandText = $"""
            WITH RECURSIVE numbers(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM numbers WHERE n < 1005)
            INSERT INTO {_options.Value.TableName} (Id, Topic, Data, CreateTime, Status, ExecutableTime, RetryCount)
            SELECT 'batch-' || n, 'batch', 'data', CASE WHEN n=1 THEN @now ELSE @old END,
                   CASE WHEN n=2 THEN 0 WHEN n=3 THEN 1 ELSE 2+n%2 END, @now, 0 FROM numbers;
            """;
        cmd.Parameters.AddWithValue("@now", DateTime.Now);
        cmd.Parameters.AddWithValue("@old", DateTime.Now.AddDays(-8));
        await cmd.ExecuteNonQueryAsync();
        await _sqliteStorageProvider.ClearOldMessagesAsync();
        cmd.CommandText = $"SELECT Id FROM {_options.Value.TableName} WHERE Topic='batch' ORDER BY Id";
        await using var reader = await cmd.ExecuteReaderAsync();
        var retained = new List<string>();
        while (await reader.ReadAsync())
            retained.Add(reader.GetString(0));
        Assert.Equal(new[] { "batch-1", "batch-2", "batch-3" }, retained);
    }

    [Fact]
    public async Task ClearOldMessagesAsync_ShouldDeleteOldMessages()
    {
        // Arrange
        var oldMessage = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "OldTopic",
            Data = "OldData",
            CreateTime = DateTime.Now.AddDays(-8),
            Status = MessageStatus.Success,
            ExecutableTime = DateTime.Now.AddMinutes(5),
            RetryCount = 0,
            Header = "OldHeader",
            Queue = "OldQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(oldMessage, CancellationToken.None);

        // Act
        await _sqliteStorageProvider.ClearOldMessagesAsync(CancellationToken.None);

        // Assert
        var cmd = _connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM {_options.Value.TableName} WHERE Id = @Id";
        cmd.Parameters.Add(new SqliteParameter("@Id", oldMessage.Id));

        var count = (long)await cmd.ExecuteScalarAsync();
        Assert.Equal(0, count);
    }

    [Fact]
    public async Task NackMessageAsync_ShouldUpdateMessageStatusToFailed()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "NackTopic",
            Data = "NackData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(5),
            RetryCount = 0,
            Header = "NackHeader",
            Queue = "NackQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        await _sqliteStorageProvider.NackMessageAsync(message, CancellationToken.None);

        // Assert
        var updatedMessage = _connection.CreateCommand();
        updatedMessage.CommandText =
            $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessage.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var status = (long)await updatedMessage.ExecuteScalarAsync();
        Assert.Equal((long)MessageStatus.Failed, status);
    }

    [Fact]
    public async Task ResetMessageAsync_ShouldUpdateMessageStatusToWaiting()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "ResetTopic",
            Data = "ResetData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Failed,
            ExecutableTime = DateTime.Now.AddMinutes(5),
            RetryCount = 0,
            Header = "ResetHeader",
            Queue = "ResetQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        await _sqliteStorageProvider.ResetMessageAsync(message, CancellationToken.None);

        // Assert
        var updatedMessage = _connection.CreateCommand();
        updatedMessage.CommandText =
            $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessage.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var status = (long)await updatedMessage.ExecuteScalarAsync();
        Assert.Equal((long)MessageStatus.Waiting, status);
    }

    [Fact]
    public async Task UpdateRetryInfoAsync_ShouldUpdateMessageRetryInfo()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "RetryTopic",
            Data = "RetryData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(5),
            RetryCount = 0,
            Header = "RetryHeader",
            Queue = "RetryQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        message.RetryCount = 1;
        message.ExecutableTime = DateTime.Now.AddMinutes(10);
        await _sqliteStorageProvider.UpdateRetryInfoAsync(message, CancellationToken.None);

        // Assert
        var updatedMessage = _connection.CreateCommand();
        updatedMessage.CommandText =
            $"SELECT RetryCount, ExecutableTime FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessage.Parameters.Add(new SqliteParameter("@Id", message.Id));

        using var reader = await updatedMessage.ExecuteReaderAsync();
        if (await reader.ReadAsync())
        {
            Assert.Equal(1, reader.GetInt32(0));
            var span = message.ExecutableTime - reader.GetDateTime(1);
            Assert.True(span < TimeSpan.FromSeconds(1));
        }
    }

    [Fact]
    public async Task ResetOutOfDateMessagesAsync_ShouldUpdateOutOfDateMessages()
    {
        // Arrange
        var oldMessage = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "OldTopic",
            Data = "OldData",
            CreateTime = DateTime.Now.AddDays(-1),
            Status = MessageStatus.Processing,
            ExecutableTime = DateTime.Now.AddMinutes(-10),
            RetryCount = 0,
            Header = "OldHeader",
            Queue = "OldQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(oldMessage, CancellationToken.None);

        // Act
        await _sqliteStorageProvider.ResetOutOfDateMessagesAsync(
            "OldTopic",
            DateTime.Now,
            CancellationToken.None
        );

        // Assert
        var updatedMessage = _connection.CreateCommand();
        updatedMessage.CommandText =
            $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessage.Parameters.Add(new SqliteParameter("@Id", oldMessage.Id));

        var status = (long)await updatedMessage.ExecuteScalarAsync();
        Assert.Equal((long)MessageStatus.Waiting, status);
    }

    [Fact]
    public async Task PollNewMessageAsync_ShouldReturnAndUpdateMessageStatus()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "PollTopic",
            Data = "PollData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(-1),
            RetryCount = 0,
            Header = "PollHeader",
            Queue = "PollQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        var polledMessage = await _sqliteStorageProvider.PollNewMessageAsync(
            "PollTopic",
            CancellationToken.None
        );

        // Assert
        Assert.NotNull(polledMessage);
        Assert.Equal(message.Id, polledMessage.Id);
        var updatedMessage = _connection.CreateCommand();
        updatedMessage.CommandText =
            $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessage.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var status = (long)await updatedMessage.ExecuteScalarAsync();
        Assert.Equal((long)MessageStatus.Processing, status);
    }

    [Fact]
    public async Task PollAllQueuesAsync_ShouldReturnDistinctQueues()
    {
        // Arrange
        var topic = "TestTopic";

        var message1 = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = topic,
            Data = "Data1",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now,
            RetryCount = 0,
            Header = "Header1",
            Queue = "Queue1",
        };

        var message2 = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = topic,
            Data = "Data2",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now,
            RetryCount = 0,
            Header = "Header2",
            Queue = "Queue2",
        };

        var message3 = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = topic,
            Data = "Data3",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now,
            RetryCount = 0,
            Header = "Header3",
            Queue = "Queue1",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message1, CancellationToken.None);
        await _sqliteStorageProvider.PublishNewMessageAsync(message2, CancellationToken.None);
        await _sqliteStorageProvider.PublishNewMessageAsync(message3, CancellationToken.None);

        // Act
        var queues = await _sqliteStorageProvider.PollAllQueuesAsync(topic, CancellationToken.None);

        // Assert
        Assert.NotNull(queues);
        Assert.Equal(2, queues.Count);
        Assert.Contains("Queue1", queues);
        Assert.Contains("Queue2", queues);
    }

    [Fact]
    public async Task AckMessageAsync_ShouldUpdateMessageStatusToSuccess()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "AckTopic",
            Data = "AckData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Processing,
            ExecutableTime = DateTime.Now.AddMinutes(5),
            RetryCount = 0,
            Header = "AckHeader",
            Queue = "AckQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        await _sqliteStorageProvider.AckMessageAsync(message, CancellationToken.None);

        // Assert
        var updatedMessage = _connection.CreateCommand();
        updatedMessage.CommandText =
            $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessage.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var status = (long)await updatedMessage.ExecuteScalarAsync();
        Assert.Equal((long)MessageStatus.Success, status);
    }

    [Fact]
    public async Task PublishNewMessageAsync_WithTransaction_ShouldInsertMessageIntoDatabase()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "TestTopic",
            Data = "TestData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(5),
            RetryCount = 0,
            Header = "TestHeader",
            Queue = "TestQueue",
        };

        using var connection = new SqliteConnection(_sqliteOptions.Value.ConnectionString);
        await connection.OpenAsync();
        using var transaction = connection.BeginTransaction();

        // Act
        await _sqliteStorageProvider.PublishNewMessageAsync(
            message,
            transaction,
            CancellationToken.None
        );
        await transaction.CommitAsync();

        // Assert
        var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT COUNT(*) FROM {_options.Value.TableName} WHERE Id = @Id";
        cmd.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var count = (long)await cmd.ExecuteScalarAsync();
        Assert.Equal(1, count);
    }

    [Fact]
    public async Task PollNewMessageAsync_WithQueue_ShouldReturnAndUpdateMessageStatus()
    {
        // Arrange
        var message = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = "PollTopic",
            Data = "PollData",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(-1),
            RetryCount = 0,
            Header = "PollHeader",
            Queue = "PollQueue",
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        var polledMessage = await _sqliteStorageProvider.PollNewMessageAsync(
            "PollTopic",
            "PollQueue",
            CancellationToken.None
        );

        // Assert
        Assert.NotNull(polledMessage);
        Assert.Equal(message.Id, polledMessage.Id);

        var updatedMessageCmd = _connection.CreateCommand();
        updatedMessageCmd.CommandText =
            $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
        updatedMessageCmd.Parameters.Add(new SqliteParameter("@Id", message.Id));

        var status = (long)await updatedMessageCmd.ExecuteScalarAsync();
        Assert.Equal((long)MessageStatus.Processing, status);
    }

    [Fact]
    public async Task PollNewMessagesAsync_ShouldClaimBatchAndUpdateStatus()
    {
        // Arrange
        var topic = "BatchTopic";
        var messages = Enumerable.Range(0, 3)
            .Select(i => new Message
            {
                Id = Guid.NewGuid().ToString(),
                Topic = topic,
                Data = $"Data{i}",
                CreateTime = DateTime.Now,
                Status = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now.AddMinutes(-1),
                RetryCount = 0,
                Header = $"Header{i}",
                Queue = $"Queue{i}",
            })
            .ToList();

        foreach (var message in messages)
            await _sqliteStorageProvider.PublishNewMessageAsync(message, CancellationToken.None);

        // Act
        var polledMessages = await _sqliteStorageProvider.PollNewMessagesAsync(topic, 2, CancellationToken.None);

        // Assert
        Assert.Equal(2, polledMessages.Count);
        Assert.All(polledMessages, m => Assert.Contains(m.Id, messages.Select(it => it.Id)));

        foreach (var message in polledMessages)
        {
            var cmd = _connection.CreateCommand();
            cmd.CommandText = $"SELECT Status FROM {_options.Value.TableName} WHERE Id = @Id";
            cmd.Parameters.Add(new SqliteParameter("@Id", message.Id));
            var status = (long)await cmd.ExecuteScalarAsync();
            Assert.Equal((long)MessageStatus.Processing, status);
        }

        // 剩下的1条消息仍然保持Waiting，可被再次领取
        var remain = await _sqliteStorageProvider.PollNewMessagesAsync(topic, 10, CancellationToken.None);
        Assert.Single(remain);
        Assert.Equal((long)MessageStatus.Processing, (long)remain[0].Status);
    }

    [Fact]
    public async Task PollNewMessagesAsync_WithQueue_ShouldOnlyClaimFromThatQueue()
    {
        // Arrange
        var topic = "BatchQueueTopic";
        var queueA = "A";
        var queueB = "B";
        var messageInQueueA = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = topic,
            Data = "DataA",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(-1),
            RetryCount = 0,
            Queue = queueA,
        };
        var messageInQueueB = new Message
        {
            Id = Guid.NewGuid().ToString(),
            Topic = topic,
            Data = "DataB",
            CreateTime = DateTime.Now,
            Status = MessageStatus.Waiting,
            ExecutableTime = DateTime.Now.AddMinutes(-1),
            RetryCount = 0,
            Queue = queueB,
        };

        await _sqliteStorageProvider.PublishNewMessageAsync(messageInQueueA, CancellationToken.None);
        await _sqliteStorageProvider.PublishNewMessageAsync(messageInQueueB, CancellationToken.None);

        // Act
        var polledMessages = await _sqliteStorageProvider.PollNewMessagesAsync(topic, queueA, 10, CancellationToken.None);

        // Assert
        var polledMessage = Assert.Single(polledMessages);
        Assert.Equal(messageInQueueA.Id, polledMessage.Id);
        Assert.Equal((long)MessageStatus.Processing, (long)polledMessage.Status);
    }

    [Fact]
    public async Task TryAcquireResetLeaseAsync_ShouldMutualExcludeAndExpire()
    {
        // 第一次获取成功
        var first = await _sqliteStorageProvider.TryAcquireResetLeaseAsync(
            TimeSpan.FromMilliseconds(200),
            CancellationToken.None
        );
        Assert.True(first);

        // 租约未过期前，其他节点获取失败
        var second = await _sqliteStorageProvider.TryAcquireResetLeaseAsync(
            TimeSpan.FromMilliseconds(200),
            CancellationToken.None
        );
        Assert.False(second);

        // 租约过期后，其他节点可重新获取
        await Task.Delay(300);
        var third = await _sqliteStorageProvider.TryAcquireResetLeaseAsync(
            TimeSpan.FromMilliseconds(200),
            CancellationToken.None
        );
        Assert.True(third);
    }

    [Fact]
    public async Task PublishNewMessagesAsync_ShouldInsertMultipleMessages()
    {
        // Arrange
        var messages = new List<Message>
        {
            new Message
            {
                Id = Guid.NewGuid().ToString(),
                Topic = "TestTopic1",
                Data = "TestData1",
                CreateTime = DateTime.Now,
                Status = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now.AddMinutes(5),
                RetryCount = 0,
                Header = "TestHeader1",
                Queue = "TestQueue1",
            },
            new Message
            {
                Id = Guid.NewGuid().ToString(),
                Topic = "TestTopic2",
                Data = "TestData2",
                CreateTime = DateTime.Now,
                Status = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now.AddMinutes(5),
                RetryCount = 0,
                Header = "TestHeader2",
                Queue = "TestQueue2",
            },
        };

        // Act
        await _sqliteStorageProvider.PublishNewMessagesAsync(messages);

        // Assert
        foreach (var message in messages)
        {
            var cmd = _connection.CreateCommand();
            cmd.CommandText = $"SELECT COUNT(*) FROM {_options.Value.TableName} WHERE Id = @Id";
            cmd.Parameters.Add(new SqliteParameter("@Id", message.Id));

            var count = (long)await cmd.ExecuteScalarAsync();
            Assert.Equal(1, count);
        }
    }

    [Fact]
    public async Task PublishNewMessagesAsync_WithTransaction_ShouldInsertMultipleMessages()
    {
        // Arrange
        var messages = new List<Message>
        {
            new Message
            {
                Id = Guid.NewGuid().ToString(),
                Topic = "TestTopic1",
                Data = "TestData1",
                CreateTime = DateTime.Now,
                Status = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now.AddMinutes(5),
                RetryCount = 0,
                Header = "TestHeader1",
                Queue = "TestQueue1",
            },
            new Message
            {
                Id = Guid.NewGuid().ToString(),
                Topic = "TestTopic2",
                Data = "TestData2",
                CreateTime = DateTime.Now,
                Status = MessageStatus.Waiting,
                ExecutableTime = DateTime.Now.AddMinutes(5),
                RetryCount = 0,
                Header = "TestHeader2",
                Queue = "TestQueue2",
            },
        };

        using var connection = new SqliteConnection(_sqliteOptions.Value.ConnectionString);
        await connection.OpenAsync();
        using var transaction = connection.BeginTransaction();

        // Act
        await _sqliteStorageProvider.PublishNewMessagesAsync(messages, transaction);
        await transaction.CommitAsync();

        // Assert
        foreach (var message in messages)
        {
            var cmd = connection.CreateCommand();
            cmd.CommandText = $"SELECT COUNT(*) FROM {_options.Value.TableName} WHERE Id = @Id";
            cmd.Parameters.Add(new SqliteParameter("@Id", message.Id));

            var count = (long)await cmd.ExecuteScalarAsync();
            Assert.Equal(1, count);
        }
    }
}
