using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using LightMQ.Diagnostics;
using LightMQ.Internal;
using LightMQ.Options;
using LightMQ.Storage;
using LightMQ.Storage.Redis;
using LightMQ.Transport;
using LightMQ.UnitTest.InternalHelpers;
using Microsoft.Extensions.Logging;
using Moq;
using StackExchange.Redis;

namespace LightMQ.UnitTest;

public class WakeupMetricsTests
{
    [Fact]
    public async Task RedisSubscription_BuffersEarlySignals_CoalescesBursts_AndUnsubscribes()
    {
        var connection = new Mock<IConnectionMultiplexer>();
        var subscriber = new Mock<ISubscriber>();
        var db = new Mock<IDatabase>();
        connection.Setup(c => c.GetDatabase(It.IsAny<int>(), It.IsAny<object>())).Returns(db.Object);
        connection.Setup(c => c.GetSubscriber(It.IsAny<object>())).Returns(subscriber.Object);
        Action<RedisChannel, RedisValue>? callback = null;
        subscriber.Setup(s => s.SubscribeAsync(It.IsAny<RedisChannel>(), It.IsAny<Action<RedisChannel, RedisValue>>(), It.IsAny<CommandFlags>()))
            .Callback<RedisChannel, Action<RedisChannel, RedisValue>, CommandFlags>((_, cb, _) => callback = cb)
            .Returns(Task.CompletedTask);
        using var provider = new RedisStorageProvider(Microsoft.Extensions.Options.Options.Create(new LightMQOptions()),
            Microsoft.Extensions.Options.Options.Create(new RedisOptions { EnableNotifications = true,
                NotificationJitter = TimeSpan.Zero, Connection = connection.Object }));
        var wake = await provider.SubscribeAsync("early", default);
        Assert.NotNull(wake);
        Assert.NotNull(callback);
        for (var i = 0; i < 100; i++) callback(default, 1);
        await wake.WaitAsync(default).WaitAsync(TimeSpan.FromSeconds(1));
        using var stop = new CancellationTokenSource();
        var waiting = wake.WaitAsync(stop.Token);
        Assert.False(waiting.IsCompleted);
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        await wake.DisposeAsync();
        subscriber.Verify(s => s.UnsubscribeAsync(It.IsAny<RedisChannel>(), callback, It.IsAny<CommandFlags>()), Times.Once);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task EmptyPoll_ShouldResumeAndEmitBalancedMetrics(bool subscribe)
    {
        var topic = Guid.NewGuid().ToString();
        using var listener = new MeterListener();
        var values = new ConcurrentDictionary<string, double>();
        void Measure(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
        {
            if (tags.Length == 1 && tags[0].Key == "topic" && Equals(tags[0].Value, topic))
                values.AddOrUpdate(instrument.Name, value, (_, previous) => previous + value);
        }
        listener.InstrumentPublished = (instrument, meter) =>
        {
            if (instrument.Meter.Name == LightMQMetrics.MeterName) meter.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>(Measure);
        listener.SetMeasurementEventCallback<long>((i, v, t, s) => Measure(i, v, t, s));
        listener.Start();
        var db = new Mock<IStorageProvider>();
        var source = db.As<IMessageWakeupSource>();
        var wake = new Mock<IMessageWakeup>();
        var signal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        wake.Setup(w => w.WaitAsync(It.IsAny<CancellationToken>())).Returns((CancellationToken token) =>
        {
            waiting.TrySetResult();
            return signal.Task.WaitAsync(token);
        });
        var setup = source.Setup(s => s.SubscribeAsync(topic, It.IsAny<CancellationToken>()));
        if (subscribe) setup.ReturnsAsync(wake.Object);
        else setup.ThrowsAsync(new TimeoutException());
        var msg = new Message { Topic = topic, Id = "first", Data = "payload" };
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var count = 0;
        db.Setup(d => d.PollNewMessagesAsync(topic, 1, It.IsAny<CancellationToken>()))
            .Returns((string _, int _, CancellationToken token) => ++count switch
            {
                1 => Task.FromResult(new List<Message>()),
                2 => Task.FromResult(new List<Message> { msg }),
                _ => Task.Delay(Timeout.Infinite, token).ContinueWith<List<Message>>(_ => [], token),
            });
        db.Setup(d => d.AckMessageAsync(msg, It.IsAny<CancellationToken>())).Callback(() => stop.Cancel()).Returns(Task.CompletedTask);
        var runner = new PollMessageTask(Mock.Of<ILogger<PollMessageTask>>(),
            MockHelper.GetMockServiceProviderWithFakeConsumer(true).Object, db.Object);
        var run = runner.RunAsync(new ConsumerInfo { ConsumerType = typeof(FakeConsumer), ConsumerOptions = new ConsumerOptions
        {
            Topic = topic, ParallelNum = 1, PollInterval = subscribe ? TimeSpan.FromMinutes(1) : TimeSpan.FromMilliseconds(10),
        } }, stop.Token);
        if (subscribe)
        {
            await waiting.Task.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1, count);
            signal.SetResult();
        }
        await run.WaitAsync(TimeSpan.FromSeconds(3));
        db.Verify(d => d.AckMessageAsync(msg, It.IsAny<CancellationToken>()), Times.Once);
        wake.Verify(w => w.DisposeAsync(), subscribe ? Times.Once() : Times.Never());
        Assert.Equal(1, values["lightmq.poll.empty"]);
        Assert.Equal(1, values["lightmq.poll.batch_size"]);
        Assert.Equal(0, values["lightmq.channel.depth"]);
        Assert.Equal(0, values["lightmq.consume.active"]);
        Assert.Contains("lightmq.consume.duration", values.Keys);
        Assert.Contains("lightmq.message.wait_duration", values.Keys);
        Assert.Contains("lightmq.ack.duration", values.Keys);
    }
}
