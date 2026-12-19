using System.Collections.Concurrent;
using System.Threading.Channels;
using StackExchange.Redis;

namespace LightMQ.Storage.Redis;

public partial class RedisStorageProvider : IMessageWakeupSource
{
    private readonly ConcurrentDictionary<Wakeup, string> _listeners = new();

    public async Task<IMessageWakeup?> SubscribeAsync(string topic, CancellationToken token)
    {
        var options = _redisOptions.Value;
        if (!options.EnableNotifications) return null;
        token.ThrowIfCancellationRequested();
        var listener = new Wakeup(this, _connection.Value.GetSubscriber(),
            RedisChannel.Literal(NotificationChannel(topic)), options);
        _listeners.TryAdd(listener, topic);
        try
        {
            await listener.StartAsync().ConfigureAwait(false);
            return listener;
        }
        catch
        {
            await listener.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    private void RememberDue(string topic, long ticks)
    {
        foreach (var (listener, name) in _listeners)
            if (name == topic) listener.Remember(ticks);
    }

    private sealed class Wakeup(RedisStorageProvider owner, ISubscriber subscriber, RedisChannel channel,
        RedisOptions options) : IMessageWakeup
    {
        // 在查询前订阅。即使通知落在空查询返回和进入等待之间，也会保留一次唤醒。
        private readonly Channel<bool> _signal = Channel.CreateBounded<bool>(1);
        private long _due;
        public void Remember(long ticks) => Interlocked.Exchange(ref _due, ticks);
        private void Signal(RedisChannel _, RedisValue value) => _signal.Writer.TryWrite(true);
        public Task StartAsync() => subscriber.SubscribeAsync(channel, Signal);

        public async Task WaitAsync(CancellationToken token)
        {
            var ms = Math.Clamp(options.NotificationFallbackInterval.TotalMilliseconds, 1, int.MaxValue);
            var due = Interlocked.Exchange(ref _due, 0);
            if (due > 0) ms = Math.Min(ms, Math.Max(1, Math.Ceiling((due - DateTime.Now.Ticks) / 10000d)));
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(TimeSpan.FromMilliseconds(ms));
            try { await _signal.Reader.ReadAsync(timeout.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) when (!token.IsCancellationRequested) { return; }
            var jitter = Math.Clamp(options.NotificationJitter.TotalMilliseconds, 0, int.MaxValue);
            if (jitter > 0) await Task.Delay(TimeSpan.FromMilliseconds(jitter * Random.Shared.NextDouble()), token);
            _signal.Reader.TryRead(out _);
        }

        public async ValueTask DisposeAsync()
        {
            if (!owner._listeners.TryRemove(this, out _)) return;
            // 仅移除本消费者的回调，外部共享连接可能还有同 Topic 的订阅者。
            await subscriber.UnsubscribeAsync(channel, Signal).ConfigureAwait(false);
        }
    }
}
