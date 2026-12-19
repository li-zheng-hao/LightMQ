using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using LightMQ.BackgroundService;
using LightMQ.Internal;
using LightMQ.Options;
using LightMQ.Storage;
using LightMQ.UnitTest;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

public class ResetMessageBackgroundServiceTests
{
    private readonly Mock<ILogger<ResetMessageBackgroundService>> _mockLogger;
    private readonly Mock<IStorageProvider> _mockStorageProvider;
    private readonly Mock<IOptions<LightMQOptions>> _mockOptions;
    private readonly Mock<IConsumerProvider> _mockConsumerProvider;
    private readonly ResetMessageBackgroundService _service;

    public ResetMessageBackgroundServiceTests()
    {
        _mockLogger = new Mock<ILogger<ResetMessageBackgroundService>>();
        _mockStorageProvider = new Mock<IStorageProvider>();
        _mockOptions = new Mock<IOptions<LightMQOptions>>();
        _mockConsumerProvider = new Mock<IConsumerProvider>();

        var options = new LightMQOptions { };
        _mockOptions.Setup(o => o.Value).Returns(options);

        _service = new ResetMessageBackgroundService(
            _mockLogger.Object,
            _mockStorageProvider.Object,
            _mockOptions.Object,
            _mockConsumerProvider.Object
        );
    }

    [Fact]
    public async Task Scan_ShouldSurviveLeaseErrorAndContinueAfterTopicError()
    {
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(4));
        _mockOptions.Object.Value.ResetOutOfDateInterval = TimeSpan.FromMilliseconds(10);
        _mockConsumerProvider.Setup(x => x.GetConsumerInfos()).Returns(new[] { "bad", "healthy" }
            .Select(t => new ConsumerInfo { ConsumerOptions = new ConsumerOptions { Topic = t, ResetInterval = TimeSpan.FromSeconds(1) } }).ToList());
        _mockStorageProvider.SetupSequence(x => x.TryAcquireResetLeaseAsync(It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new TimeoutException()).ReturnsAsync(true);
        _mockStorageProvider.Setup(x => x.ResetOutOfDateMessagesAsync("bad", It.IsAny<DateTime>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new TimeoutException());
        _mockStorageProvider.Setup(x => x.ResetOutOfDateMessagesAsync("healthy", It.IsAny<DateTime>(), It.IsAny<CancellationToken>()))
            .Callback(() => stop.Cancel()).Returns(Task.CompletedTask);
        await _service.ExecuteAsync(stop.Token);
        _mockStorageProvider.Verify(x => x.ResetOutOfDateMessagesAsync("healthy", It.IsAny<DateTime>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ExecuteAsync_ShouldResetMessages_WhenNotCancelled()
    {
        // Arrange
        var cancellationToken = new CancellationTokenSource();
        cancellationToken.CancelAfter(500); // 设置取消时间

        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                ResetInterval = TimeSpan.FromMinutes(1),
            },
        };
        _mockConsumerProvider
            .Setup(cp => cp.GetConsumerInfos())
            .Returns(new List<ConsumerInfo> { consumerInfo });

        _mockStorageProvider
            .Setup(sp =>
                sp.ResetOutOfDateMessagesAsync(
                    It.IsAny<string>(),
                    It.IsAny<DateTime>(),
                    It.IsAny<CancellationToken>()
                ))
            .Returns(Task.CompletedTask);

        _mockStorageProvider
            .Setup(sp => sp.TryAcquireResetLeaseAsync(It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        // Act
        await _service.ExecuteAsync(cancellationToken.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp =>
                sp.ResetOutOfDateMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<DateTime>(),
                    It.IsAny<CancellationToken>()
                ),
            Times.AtLeastOnce
        );
        _mockLogger.VerifyLogging("重置超时消息状态完成");
    }

    [Fact]
    public async Task ExecuteAsync_ShouldNotReset_WhenLeaseNotAcquired()
    {
        // Arrange
        var cancellationToken = new CancellationTokenSource();
        cancellationToken.CancelAfter(500); // 设置取消时间

        var consumerInfo = new ConsumerInfo
        {
            ConsumerOptions = new ConsumerOptions
            {
                Topic = "test-topic",
                ResetInterval = TimeSpan.FromMinutes(1),
            },
        };
        _mockConsumerProvider
            .Setup(cp => cp.GetConsumerInfos())
            .Returns(new List<ConsumerInfo> { consumerInfo });

        // 未获取到租约（其他节点是主节点），本轮不执行重置扫描
        _mockStorageProvider
            .Setup(sp => sp.TryAcquireResetLeaseAsync(It.IsAny<TimeSpan>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        // Act
        await _service.ExecuteAsync(cancellationToken.Token);

        // Assert
        _mockStorageProvider.Verify(
            sp =>
                sp.ResetOutOfDateMessagesAsync(
                    consumerInfo.ConsumerOptions.Topic,
                    It.IsAny<DateTime>(),
                    It.IsAny<CancellationToken>()
                ),
            Times.Never
        );
        _mockLogger.VerifyLogging("重置超时消息状态完成", times: Times.Never());
    }
}
