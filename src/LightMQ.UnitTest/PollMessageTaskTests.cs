using System.Threading;
using System.Threading.Tasks;
using LightMQ.Consumer;
using LightMQ.Internal;
using LightMQ.Options;
using LightMQ.Storage;
using LightMQ.Transport;
using LightMQ.UnitTest;
using LightMQ.UnitTest.InternalHelpers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Moq;
using Xunit;

public class PollMessageTaskTests
{
    private readonly Mock<ILogger<PollMessageTask>> _mockLogger;
    private readonly Mock<IStorageProvider> _mockStorageProvider;
    private readonly Mock<IMessageConsumer> _mockConsumer;
    private readonly PollMessageTask _pollMessageTask;
    private readonly Mock<IServiceProvider> _mockServiceProvider;

    public PollMessageTaskTests()
    {
        _mockLogger = new Mock<ILogger<PollMessageTask>>();
        _mockStorageProvider = new Mock<IStorageProvider>();
        _mockStorageProvider.As<IMessageLeaseStorage>();
        _mockConsumer = new Mock<IMessageConsumer>();
        _mockServiceProvider = MockHelper.GetMockServiceProviderWithFakeConsumer(true);

        _pollMessageTask = new PollMessageTask(
            _mockLogger.Object,
            _mockServiceProvider.Object,
            _mockStorageProvider.Object
        );
    }

    [Fact]
    public async Task SharedAck_ShouldRetryOneBatchAndFlushLastReceiptOnDispose()
    {
        var provider = new Mock<IStorageProvider>();
        var batch = provider.As<ILeaseBatchStorage>();
        var attempts = new List<int>();
        batch.Setup(x => x.ApplyAsync(LeaseOperation.Ack, It.IsAny<IReadOnlyList<Message>>(), It.IsAny<CancellationToken>()))
            .Returns((LeaseOperation _, IReadOnlyList<Message> rows, CancellationToken token) =>
            {
                attempts.Add(rows.Count);
                if (attempts.Count == 1) throw new TimeoutException();
                return Task.FromResult(rows.Select(m => new LeaseKey(m.Id, m.LeaseId!)).ToHashSet());
            });
        var service = new MessageSettlement(provider.Object, new LightMQOptions
        {
            EnableBatchAck = true, AckBufferCapacity = 2, AckBatchSize = 2, AckFlushInterval = TimeSpan.FromSeconds(30),
        }, _mockLogger.Object);
        Task Write(string id) => service.WriteAsync(new Message { Id = id, LeaseId = id, Topic = "test" }, LeaseOperation.Ack);
        await Task.WhenAll(Write("1"), Write("2")).WaitAsync(TimeSpan.FromSeconds(4));
        var last = Write("3");
        await service.DisposeAsync();
        await last.WaitAsync(TimeSpan.FromSeconds(2));
        Assert.Equal(new[] { 2, 2, 1 }, attempts);
    }

    [Fact]
    public void RetryDelay_ShouldPreserveDefaultAndRespectBackoffCap()
    {
        var options = new ConsumerOptions { RetryInterval = TimeSpan.FromSeconds(2), MaxRetryInterval = TimeSpan.FromSeconds(12) };
        Assert.Equal(options.RetryInterval, PollMessageTask.RetryDelay(options, 4));
        options.UseExponentialRetry = true;
        Assert.InRange(PollMessageTask.RetryDelay(options, 3).TotalSeconds, 6.4, 9.6);
        Assert.Equal(options.MaxRetryInterval, PollMessageTask.RetryDelay(options, 6));
    }

    [Fact]
    public async Task Prefetch_ShouldRenewBothRunningAndBufferedMessages_AndReturnBufferOnStop()
    {
        var info = new ConsumerInfo
        {
            ConsumerType = typeof(FakeConsumer),
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "lease", ParallelNum = 1, PrefetchCount = 4, PollBatchCount = 3,
                RefillThreshold = 1, ResetInterval = TimeSpan.FromMilliseconds(300),
            },
        };
        var messages = Enumerable.Range(1, 3).Select(n => new Message
        {
            Id = n.ToString(), LeaseId = Guid.NewGuid().ToString(), Topic = "lease", Data = "payload",
        }).ToList();
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var renewed = new HashSet<string>();
        var leases = _mockStorageProvider.As<IMessageLeaseStorage>();
        leases.Setup(x => x.RenewLeaseAsync(It.IsAny<Message>(), It.IsAny<CancellationToken>()))
            .Returns((Message msg, CancellationToken _) =>
            {
                renewed.Add(msg.Id);
                if (renewed.Count == 3) stop.Cancel();
                return Task.FromResult(true);
            });
        _mockServiceProvider.Setup(sp => sp.GetService(typeof(FakeConsumer))).Returns(new FakeConsumer { Seconds = 10 });
        _mockStorageProvider.Setup(sp => sp.PollNewMessagesAsync("lease", 3, It.IsAny<CancellationToken>()))
            .ReturnsAsync(messages);
        await _pollMessageTask.RunAsync(info, stop.Token).WaitAsync(TimeSpan.FromSeconds(7));
        Assert.Equal(3, renewed.Count);
        _mockStorageProvider.Verify(sp => sp.PollNewMessagesAsync("lease", It.IsAny<int>(), It.IsAny<CancellationToken>()), Times.Once);
        foreach (var msg in messages)
            _mockStorageProvider.Verify(sp => sp.ResetMessageAsync(msg, It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task RunAsync_ShouldRecoverAfterPollTimeoutAndFailedAck_WithoutRetryingBusiness()
    {
        var info = new ConsumerInfo
        {
            ConsumerType = typeof(FakeConsumer),
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test", ParallelNum = 1, RetryCount = 1, PollInterval = TimeSpan.FromMilliseconds(10),
            },
        };
        var first = new Message { Id = "first", Topic = "test", Data = "1" };
        var next = new Message { Id = "next", Topic = "test", Data = "2" };
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var polls = 0;
        _mockServiceProvider.Setup(sp => sp.GetService(typeof(FakeConsumer))).Returns(new FakeConsumer());
        _mockStorageProvider.Setup(sp => sp.PollNewMessagesAsync("test", 1, It.IsAny<CancellationToken>()))
            .Returns(() => ++polls switch
            {
                1 => Task.FromException<List<Message>>(new TaskCanceledException("storage timeout")),
                2 => Task.FromResult(new List<Message> { first }),
                3 => Task.FromResult(new List<Message> { next }),
                _ => Task.FromResult(new List<Message>()),
            });
        _mockStorageProvider.Setup(sp => sp.AckMessageAsync(first, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new TimeoutException());
        _mockStorageProvider.Setup(sp => sp.AckMessageAsync(next, It.IsAny<CancellationToken>()))
            .Callback(() => stop.Cancel()).Returns(Task.CompletedTask);

        await _pollMessageTask.RunAsync(info, stop.Token).WaitAsync(TimeSpan.FromSeconds(7));

        _mockStorageProvider.Verify(sp => sp.AckMessageAsync(next, It.IsAny<CancellationToken>()), Times.Once);
        _mockStorageProvider.Verify(sp => sp.UpdateRetryInfoAsync(first, It.IsAny<CancellationToken>()), Times.Never);
        _mockStorageProvider.Verify(sp => sp.NackMessageAsync(first, It.IsAny<CancellationToken>()), Times.Never);
        _mockStorageProvider.Verify(sp => sp.ResetMessageAsync(first, It.IsAny<CancellationToken>()), Times.Never);
    }

    [Fact]
    public void PollDelay_ShouldBackOffWithinJitterAndCap()
    {
        var interval = TimeSpan.FromSeconds(1);
        Assert.InRange(PollMessageTask.GetPollDelay(interval, 0, true).TotalMilliseconds, 1600d, 2400d);
        Assert.InRange(PollMessageTask.GetPollDelay(interval, 3).TotalMilliseconds, 3200d, 4800d);
        Assert.InRange(PollMessageTask.GetPollDelay(interval, 10).TotalMilliseconds, 24000d, 30000d);
    }

    [Fact]
    public async Task ConsumeMessageUnhandledException_WhenConsumeMessageThrowsException_ShouldNack()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
                EnableRandomQueue = true,
            },
            ConsumerType = typeof(FakeConsumer),
        };
        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 3,
            Queue = null,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    null,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockStorageProvider
            .SetupSequence(it =>
                it.PollAllQueuesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<string?> { null });

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ThrowException = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(500); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.NackMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task ConsumeMessageUnhandledException_WhenConsumeMessageThrowsException_ShouldUpdateRetry()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
                EnableRandomQueue = true,
            },
            ConsumerType = typeof(FakeConsumer),
        };
        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
            Queue = null,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    null,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockStorageProvider
            .SetupSequence(it =>
                it.PollAllQueuesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<string?> { null });

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ThrowException = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(500); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.UpdateRetryInfoAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_PickRandomQueueMessage_WhenPublishSingleMessageWithNullQueue()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
                EnableRandomQueue = true,
            },
            ConsumerType = typeof(FakeConsumer),
        };
        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
            Queue = null,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    null,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockStorageProvider
            .SetupSequence(it =>
                it.PollAllQueuesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<string?> { null });

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true });

        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.SuccessResult);

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(500); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_PickRandomQueueMessage_WhenPublishMessagesWithNullQueue()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
                EnableRandomQueue = true,
            },
            ConsumerType = typeof(FakeConsumer),
        };
        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
            Queue = null,
        };
        var message2 = new Message
        {
            Id = "2",
            Topic = "test-topic",
            Data = "test data2",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
            Queue = "queue2",
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    null,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());
        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    "queue2",
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message2 })
            .ReturnsAsync(new List<Message>());
        _mockStorageProvider
            .SetupSequence(it =>
                it.PollAllQueuesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<string?> { null, "queue2" })
            .ReturnsAsync(new List<string?> { null });

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true });

        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.SuccessResult);

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(500); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message2, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_PickRandomQueueMessage_WhenMultiQueue()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
                EnableRandomQueue = true,
            },
            ConsumerType = typeof(FakeConsumer),
        };
        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
            Queue = "queue1",
        };
        var message2 = new Message
        {
            Id = "2",
            Topic = "test-topic",
            Data = "test data2",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
            Queue = "queue2",
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    "queue1",
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());
        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    "queue2",
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message2 })
            .ReturnsAsync(new List<Message>());
        _mockStorageProvider
            .Setup(it =>
                it.PollAllQueuesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<string> { "queue1", "queue2" });

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true });

        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.SuccessResult);

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(500); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message2, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldRetryMessage_WhenConsumerReturnFalse()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());
        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = false });

        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.SuccessResult);

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.UpdateRetryInfoAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldConsumeMessage_WhenMessageIsAvailable()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());
        ;
        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.SuccessResult);

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldHandleException_WhenPollingMessageFails()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        _mockStorageProvider
            .Setup(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ThrowsAsync(new System.Exception("Polling error"));

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100); // 设置取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockLogger.VerifyLogging("拉取消息出现异常", LogLevel.Error);
    }

    [Fact]
    public async Task RunAsync_ShouldResetMessageStatus_WhenCancelled()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Processing,
            RetryCount = 0,
        };
        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true, Seconds = 5 });

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100); // 设置较短的取消时间

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp => sp.ResetMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallAckMessageAsyncWithoutCancellationToken_WhenMessageConsumedSuccessfully()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证AckMessageAsync被调用，使用默认CancellationToken
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.Is<CancellationToken>(ct => ct == default)),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallUpdateRetryInfoAsyncWithoutCancellationToken_WhenMessageRetryNeeded()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = false });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证UpdateRetryInfoAsync被调用，使用默认CancellationToken
        _mockStorageProvider.Verify(
            sp => sp.UpdateRetryInfoAsync(message, It.Is<CancellationToken>(ct => ct == default)),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallNackMessageAsyncWithoutCancellationToken_WhenRetryLimitExceeded()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 2,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 2, // 已达到重试上限
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = false });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证NackMessageAsync被调用，使用默认CancellationToken
        _mockStorageProvider.Verify(
            sp => sp.NackMessageAsync(message, It.Is<CancellationToken>(ct => ct == default)),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallNackMessageAsyncWithoutCancellationToken_WhenExceptionAndRetryLimitExceeded()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 1,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 1, // 已达到重试上限
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ThrowException = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证异常情况下NackMessageAsync被调用，使用默认CancellationToken
        _mockStorageProvider.Verify(
            sp => sp.NackMessageAsync(message, It.Is<CancellationToken>(ct => ct == default)),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallUpdateRetryInfoAsyncWithoutCancellationToken_WhenExceptionAndRetryAvailable()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0, // 还可以重试
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ThrowException = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证异常情况下UpdateRetryInfoAsync被调用，使用默认CancellationToken
        _mockStorageProvider.Verify(
            sp => sp.UpdateRetryInfoAsync(message, It.Is<CancellationToken>(ct => ct == default)),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallRequeueMessageAsync_WhenConsumerReturnsRequeueResult()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true, ReturnRequeue = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证RequeueMessageAsync被调用
        _mockStorageProvider.Verify(
            sp => sp.RequeueMessageAsync(message),
            Times.Once
        );
        // 验证不会调用AckMessageAsync
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Never
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallRequeueMessageAsyncWithoutCancellationToken_WhenConsumerReturnsRequeueResult()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = true, ReturnRequeue = true });

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证RequeueMessageAsync被调用，且不需要CancellationToken参数（根据接口定义）
        _mockStorageProvider.Verify(
            sp => sp.RequeueMessageAsync(message),
            Times.Once
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallUpdateRetryInfoAsync_WhenConsumerReturnsFailResultAndRetryAvailable()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 3,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 0,
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = false });

        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.FailResult());

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证UpdateRetryInfoAsync被调用（因为IsSuccess=false且还有重试次数）
        _mockStorageProvider.Verify(
            sp => sp.UpdateRetryInfoAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
        // 验证不会调用AckMessageAsync和RequeueMessageAsync
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Never
        );
        _mockStorageProvider.Verify(
            sp => sp.RequeueMessageAsync(message),
            Times.Never
        );
    }

    [Fact]
    public async Task RunAsync_ShouldCallNackMessageAsync_WhenConsumerReturnsFailResultAndRetryLimitExceeded()
    {
        // Arrange
        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                PollInterval = TimeSpan.FromSeconds(0.1),
                RetryCount = 2,
                RetryInterval = TimeSpan.FromSeconds(1),
            },
            ConsumerType = typeof(FakeConsumer),
        };

        var message = new Message
        {
            Id = "1",
            Topic = "test-topic",
            Data = "test data",
            Status = MessageStatus.Waiting,
            RetryCount = 2, // 已达到重试上限
        };

        _mockStorageProvider
            .SetupSequence(sp =>
                sp.PollNewMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<int>(),
                    It.IsAny<CancellationToken>()
                )
            )
            .ReturnsAsync(new List<Message> { message })
            .ReturnsAsync(new List<Message>());

        _mockServiceProvider
            .Setup(sp => sp.GetService(typeof(FakeConsumer)))
            .Returns(new FakeConsumer() { ReturnResult = false });

        _mockConsumer
            .Setup(c => c.ConsumeAsync(message.Data, It.IsAny<CancellationToken>()))
            .ReturnsAsync(ConsumeResult.FailResult());

        var cancellationTokenSource = new CancellationTokenSource();
        cancellationTokenSource.CancelAfter(100);

        // Act
        await _pollMessageTask.RunAsync(consumerInfo, cancellationTokenSource.Token);

        // Assert - 验证NackMessageAsync被调用（因为IsSuccess=false且已达到重试上限）
        _mockStorageProvider.Verify(
            sp => sp.NackMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Once
        );
        // 验证不会调用UpdateRetryInfoAsync、AckMessageAsync和RequeueMessageAsync
        _mockStorageProvider.Verify(
            sp => sp.UpdateRetryInfoAsync(message, It.IsAny<CancellationToken>()),
            Times.Never
        );
        _mockStorageProvider.Verify(
            sp => sp.AckMessageAsync(message, It.IsAny<CancellationToken>()),
            Times.Never
        );
        _mockStorageProvider.Verify(
            sp => sp.RequeueMessageAsync(message),
            Times.Never
        );
    }
}
