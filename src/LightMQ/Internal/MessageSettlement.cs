using System.Diagnostics;
using LightMQ.Diagnostics;
using System.Threading.Channels;
using LightMQ.Options;
using LightMQ.Storage;
using LightMQ.Transport;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LightMQ.Internal;

/// <summary>节点共享回执队列。每个请求等待实际存储结果，满载时由 Channel 施加背压。</summary>
internal sealed class MessageSettlement : IAsyncDisposable
{
    private sealed record Receipt(Message Message, TaskCompletionSource<bool> Completion);
    private readonly IStorageProvider _storage;
    private readonly ILogger _logger;
    private readonly LightMQOptions _options;
    private readonly Channel<Receipt>? _acks;
    private readonly Task _pump = Task.CompletedTask;

    public MessageSettlement(IStorageProvider storage, IOptions<LightMQOptions> options, ILogger<MessageSettlement> logger)
        : this(storage, options.Value, logger) { }

    internal MessageSettlement(IStorageProvider storage, LightMQOptions options, ILogger logger)
    {
        _storage = storage;
        _options = options;
        _logger = logger;
        if (!options.EnableBatchAck || storage is not ILeaseBatchStorage) return;
        if (options.AckBatchSize is < 1 or > 500 || options.AckBufferCapacity < 1 ||
            options.AckFlushInterval <= TimeSpan.Zero || options.AckFlushInterval.TotalMilliseconds > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(options), "ACK 批量大小须为 1~500，容量和刷新间隔须为正值");
        _acks = Channel.CreateBounded<Receipt>(new BoundedChannelOptions(options.AckBufferCapacity) { SingleReader = true });
        _pump = PumpAsync(_acks.Reader);
    }

    public async Task WriteAsync(Message message, LeaseOperation operation)
    {
        if (operation != LeaseOperation.Ack)
        {
            await WriteCoreAsync(message, operation).ConfigureAwait(false);
            return;
        }
        var start = Stopwatch.GetTimestamp();
        var tag = LightMQMetrics.Topic(message.Topic);
        try { await WriteCoreAsync(message, operation).ConfigureAwait(false); }
        catch
        {
            LightMQMetrics.AckFailure.Add(1, tag);
            throw;
        }
        finally { LightMQMetrics.Ack.Record(Stopwatch.GetElapsedTime(start).TotalSeconds, tag); }
    }

    private async Task WriteCoreAsync(Message message, LeaseOperation operation)
    {
        bool accepted;
        if (message.LeaseId == null || _storage is not ILeaseBatchStorage batch)
        {
            // 旧 Provider 没有所有权检查，不能在结果不明时盲目重放。
            await (operation switch
            {
                LeaseOperation.Ack => _storage.AckMessageAsync(message),
                LeaseOperation.Nack => _storage.NackMessageAsync(message),
                LeaseOperation.Retry => _storage.UpdateRetryInfoAsync(message),
                LeaseOperation.Requeue => _storage.RequeueMessageAsync(message),
                LeaseOperation.Reset => _storage.ResetMessageAsync(message),
                _ => throw new ArgumentOutOfRangeException(nameof(operation)),
            }).ConfigureAwait(false);
            return;
        }
        if (operation == LeaseOperation.Ack && _acks != null)
        {
            var receipt = new Receipt(message, new(TaskCreationOptions.RunContinuationsAsynchronously));
            await _acks.Writer.WriteAsync(receipt).ConfigureAwait(false);
            accepted = await receipt.Completion.Task.ConfigureAwait(false);
        }
        else
        {
            var updated = await CommitAsync(batch, operation, [message]).ConfigureAwait(false);
            accepted = updated.Contains(new(message.Id, message.LeaseId));
        }
        if (!accepted && operation == LeaseOperation.Ack)
            LightMQMetrics.AckFailure.Add(1, LightMQMetrics.Topic(message.Topic));
        if (!accepted)
            _logger.LogWarning("消息已经提交或领取权失效，停止回写 {Operation}: {Topic}/{Id}", operation, message.Topic, message.Id);
    }

    private async Task<HashSet<LeaseKey>> CommitAsync(ILeaseBatchStorage storage, LeaseOperation operation, Message[] messages)
    {
        for (var attempt = 0; ; attempt++)
        {
            try { return await storage.ApplyAsync(operation, messages).ConfigureAwait(false); }
            catch (Exception ex) when (attempt < 3)
            {
                _logger.LogWarning(ex, "{Operation} 回写异常，第 {Attempt} 次重试", operation, attempt + 1);
                await Task.Delay((200 << attempt) + Random.Shared.Next(100)).ConfigureAwait(false);
            }
        }
    }

    private async Task PumpAsync(ChannelReader<Receipt> reader)
    {
        while (await reader.WaitToReadAsync().ConfigureAwait(false))
        {
            var items = new List<Receipt>(_options.AckBatchSize);
            using var deadline = new CancellationTokenSource(_options.AckFlushInterval);
            try
            {
                do
                {
                    while (items.Count < _options.AckBatchSize && reader.TryRead(out var item)) items.Add(item);
                } while (items.Count < _options.AckBatchSize && await reader.WaitToReadAsync(deadline.Token).ConfigureAwait(false));
            }
            catch (OperationCanceledException) when (deadline.IsCancellationRequested) { }
            await Task.WhenAll(items.GroupBy(r => r.Message.Topic).Select(FlushAsync)).ConfigureAwait(false);
        }
    }

    private async Task FlushAsync(IGrouping<string, Receipt> group)
    {
        try
        {
            var result = await CommitAsync((ILeaseBatchStorage)_storage, LeaseOperation.Ack,
                group.Select(r => r.Message).ToArray()).ConfigureAwait(false);
            foreach (var r in group)
                r.Completion.TrySetResult(result.Contains(new(r.Message.Id, r.Message.LeaseId!)));
        }
        catch (Exception ex)
        {
            foreach (var r in group) r.Completion.TrySetException(ex);
        }
    }

    public async ValueTask DisposeAsync()
    {
        _acks?.Writer.TryComplete();
        await _pump.ConfigureAwait(false);
    }
}
