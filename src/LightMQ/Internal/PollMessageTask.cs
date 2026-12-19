using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading.Channels;
using LightMQ.Consumer;
using LightMQ.Diagnostics;
using LightMQ.Options;
using LightMQ.Storage;
using LightMQ.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace LightMQ.Internal;

internal class PollMessageTask:IPollMessageTask
{
    protected static readonly DiagnosticListener _diagnosticListener =
        new(DiagnosticsListenserNames.DiagnosticListenerName);

    private readonly ILogger<PollMessageTask> _logger;
    private readonly IServiceProvider _serviceProvider;
    private readonly IStorageProvider _storageProvider;
    private readonly MessageSettlement _settlement;
    private ConsumerInfo? _consumerInfo;
    private string? _lastQueue;

    /// <summary>
    /// 已领取但还未完成处理(ACK/NACK/重试/重新入队)的消息，用于任务退出时批量重置状态
    /// </summary>
    private readonly ConcurrentDictionary<(string Id, string? Lease), Message> _leasedMessages = new();

    /// <summary>
    /// 已领取并写入Channel但还未被消费者取走的消息数，用于限制领取数量不超过Channel容量
    /// </summary>
    private int _pendingClaimCount;
    private int _refillThreshold;
    private readonly Channel<bool> _refill = Channel.CreateBounded<bool>(1);

    /// <summary>
    /// 连续空轮询次数，用于空队列时指数退避，避免空转轮询数据库
    /// </summary>
    private int _consecutiveEmptyPolls;

    public PollMessageTask(ILogger<PollMessageTask> logger,IServiceProvider serviceProvider,IStorageProvider storageProvider, MessageSettlement? settlement = null)
    {
        _logger = logger;
        _serviceProvider = serviceProvider;
        _storageProvider = storageProvider;
        _settlement = settlement ?? new MessageSettlement(storageProvider, new LightMQOptions(), logger);
    }

    /// <summary>
    /// 是否正在运行
    /// </summary>
    public bool IsRunning { get;private set; }

    public ConsumerInfo? GetConsumerInfo()
    {
        return _consumerInfo;
    }

    /// <summary>
    /// 运行一个消费者的消费任务：
    /// 单个生产者线程从数据库批量领取消息写入有界 Channel，
    /// ParallelNum 个消费者线程从 Channel 取消息执行消费方法并确认。
    /// 相比"每个并发数各自轮询一次数据库"，数据库轮询频率从 ParallelNum/轮询间隔 降到 1/轮询间隔。
    /// </summary>
    public async Task RunAsync(ConsumerInfo consumerInfo,CancellationToken stoppingToken)
    {
        _consumerInfo = consumerInfo;
        IsRunning = true;

        // ParallelNum 表示本地消费并发度；未配置时默认按 1 处理，避免消费者不消费
        var parallelNum = Math.Max(1, consumerInfo.ConsumerOptions.ParallelNum);
        if (consumerInfo.ConsumerOptions.ParallelNum <= 0)
            _logger.LogWarning($"{consumerInfo.ConsumerOptions.Topic}消费者没有配置ParallelNum，默认使用1个并发");

        // Channel 容量即本地缓冲大小：配合批量领取既能提高吞吐，又不会向数据库无限领取
        var options = consumerInfo.ConsumerOptions;
        var capacity = Math.Max(1, options.PrefetchCount ?? parallelNum);
        _refillThreshold = Math.Clamp(options.RefillThreshold ?? (capacity - 1), 0, capacity - 1);
        var channel = Channel.CreateBounded<Message>(new BoundedChannelOptions(capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = true,
        });

        try
        {
            using var heartbeat = new CancellationTokenSource();
            var renewals = RenewLeasesAsync(options, heartbeat.Token);
            var producerTask = Task.Run(
                () => PollAndPublishAsync(channel.Writer, capacity, stoppingToken),
                CancellationToken.None
            );
            var allTasks = Enumerable.Range(0, parallelNum)
                .Select(_ => Task.Run(
                    () => ConsumeFromChannelAsync(channel.Reader, stoppingToken),
                    CancellationToken.None
                ))
                .Append(producerTask)
                .ToArray();

            // 等待所有生产者/消费者彻底退出（例如正在处理中的消息自然完成或响应取消）
            try
            {
                await Task.WhenAll(allTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception e)
            {
                _logger.LogError(e, "消费消息收尾时出现未处理异常");
            }

            await heartbeat.CancelAsync();
            await renewals.ConfigureAwait(false);
            // 将缓冲中未处理的消息重置为等待消费，避免任务退出后消息停留在Processing状态
            await ResetLeasedMessagesAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            await ResetLeasedMessagesAsync().ConfigureAwait(false);
        }
        catch (Exception e)
        {
            _logger.LogError(e, "消费消息出现未处理异常");
        }
        finally
        {
            _logger.LogInformation($"{_consumerInfo!.ConsumerOptions.Topic}主题消费者停止消费");
            var pending = Interlocked.Exchange(ref _pendingClaimCount, 0);
            if (pending > 0) LightMQMetrics.Depth.Add(-pending, LightMQMetrics.Topic(consumerInfo.ConsumerOptions.Topic));
            IsRunning = false;
        }
    }

    /// <summary>
    /// 生产者：按 Channel 可用空间批量领取消息并写入 Channel，
    /// 队列为空时按 PollInterval 休眠等待。
    /// </summary>
    private async Task PollAndPublishAsync(ChannelWriter<Message> writer, int capacity, CancellationToken stoppingToken)
    {
        var failures = 0;
        var topic = _consumerInfo!.ConsumerOptions.Topic;
        var tag = LightMQMetrics.Topic(topic);
        IMessageWakeup? wakeup = null;
        var subscribeAfter = DateTime.MinValue;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    // 只有一个生产者。低水位信号可合并，醒来后重新检查真实容量。
                    while (Volatile.Read(ref _pendingClaimCount) > _refillThreshold)
                        await _refill.Reader.ReadAsync(stoppingToken).ConfigureAwait(false);
                    if (wakeup == null && _storageProvider is IMessageWakeupSource source && DateTime.UtcNow >= subscribeAfter)
                    {
                        try
                        {
                            wakeup = await source.SubscribeAsync(topic, stoppingToken).ConfigureAwait(false);
                            subscribeAfter = DateTime.MaxValue;
                        }
                        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                        {
                            subscribeAfter = DateTime.UtcNow.AddSeconds(30);
                            _logger.LogWarning(ex, "{Topic} 订阅失败，暂用普通轮询", topic);
                        }
                    }
                    var batchSize = Math.Max(1, _consumerInfo!.ConsumerOptions.PollBatchCount);
                    var freeSlots = capacity - Volatile.Read(ref _pendingClaimCount);
                    LightMQMetrics.Poll.Add(1, tag);
                    var messages = await PollNewMessagesAsync(Math.Min(batchSize, freeSlots), stoppingToken).ConfigureAwait(false);
                    LightMQMetrics.Batch.Record(messages.Count, tag);
                    if (messages.Count == 0)
                    {
                        LightMQMetrics.Empty.Add(1, tag);
                        // 空队列退避：连续领不到时等待时间翻倍，上限为 PollInterval 的 2 倍，
                        // 队列空闲时数据库基本静默，有消息时立即恢复高频轮询
                        failures = 0;
                        _consecutiveEmptyPolls = Math.Min(2, _consecutiveEmptyPolls + 1);
                        if (wakeup != null) await wakeup.WaitAsync(stoppingToken).ConfigureAwait(false);
                        else await Task.Delay(GetEmptyQueueDelay(), stoppingToken).ConfigureAwait(false);
                        continue;
                    }

                    // 领取到消息，重置退避
                    failures = 0;
                    _consecutiveEmptyPolls = 0;
                    // 整批先登记，取消时尚未写入 Channel 的消息也可以归还。
                    foreach (var message in messages)
                        _leasedMessages.TryAdd((message.Id, message.LeaseId), message);
                    foreach (var message in messages)
                    {
                        message.BufferedAt = Stopwatch.GetTimestamp();
                        LightMQMetrics.Depth.Add(1, tag);
                        Interlocked.Increment(ref _pendingClaimCount);
                        await writer.WriteAsync(message, stoppingToken).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception e)
                {
                    LightMQMetrics.PollFailure.Add(1, tag);
                    _logger.LogError(e, "拉取消息出现异常");
                    failures = Math.Min(10, failures + 1);
                    await Task.Delay(GetPollDelay(_consumerInfo!.ConsumerOptions.PollInterval, failures), stoppingToken)
                        .ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        finally
        {
            writer.TryComplete();
            if (wakeup != null)
            {
                try { await wakeup.DisposeAsync().ConfigureAwait(false); }
                catch (Exception ex) { _logger.LogWarning(ex, "取消订阅失败：{Topic}", topic); }
            }
        }
    }

    private TimeSpan GetEmptyQueueDelay() =>
        GetPollDelay(_consumerInfo!.ConsumerOptions.PollInterval, 0, _consecutiveEmptyPolls >= 2);

    // 保留空队列的 1x/2x 节奏；故障单独指数退避。加入抖动以分散多节点重试。
    internal static TimeSpan GetPollDelay(TimeSpan interval, int failures, bool repeatedEmpty = false)
    {
        var ms = interval.TotalMilliseconds;
        if (failures > 0)
            ms = Math.Min(30000, Math.Max(100, ms) * (1 << (failures - 1)));
        else if (repeatedEmpty)
            ms *= 2;

        var jitter = 0.8 + Random.Shared.NextDouble() * 0.4;
        return TimeSpan.FromMilliseconds(Math.Clamp(ms * jitter, 1, failures > 0 ? 30000 : int.MaxValue));
    }

    /// <summary>
    /// 消费者：从 Channel 取消息执行消费
    /// </summary>
    private async Task ConsumeFromChannelAsync(ChannelReader<Message> reader, CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested && await reader.WaitToReadAsync(stoppingToken).ConfigureAwait(false))
            {
                while (!stoppingToken.IsCancellationRequested && reader.TryRead(out var message))
                {
                    var tag = LightMQMetrics.Topic(message.Topic);
                    LightMQMetrics.Depth.Add(-1, tag);
                    if (Interlocked.Decrement(ref _pendingClaimCount) == _refillThreshold)
                        _refill.Writer.TryWrite(true);
                    if (!_leasedMessages.ContainsKey((message.Id, message.LeaseId)))
                        continue; // 排队时已失去租约
                    try
                    {
                        LightMQMetrics.Wait.Record(Stopwatch.GetElapsedTime(message.BufferedAt).TotalSeconds, tag);
                        await ConsumeMessageAsync(message, stoppingToken).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        // 写入可能已提交，不能把 ACK 异常当作业务失败重新入队。
                        _logger.LogError(ex, "消息处理或状态回写异常，需核对存储状态：{Topic}/{Id}", message.Topic, message.Id);
                        if (!stoppingToken.IsCancellationRequested)
                            await Task.Delay(GetPollDelay(_consumerInfo!.ConsumerOptions.PollInterval, 1), stoppingToken)
                                .ConfigureAwait(false);
                    }
                    finally
                    {
                        // 仅保留尚未处理的预取消息，避免故障时无限积累或退出时覆盖已提交的状态。
                        _leasedMessages.TryRemove((message.Id, message.LeaseId), out _);
                    }
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
    }

    private async Task RenewLeasesAsync(ConsumerOptions options, CancellationToken token)
    {
        if (_storageProvider is not IMessageLeaseStorage storage ||
            options.ResetInterval is not { } timeout || timeout <= TimeSpan.Zero)
            return;

        // 每个消费者共用一个定时器，覆盖正在执行和仍在等待的消息。
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(
            Math.Clamp(timeout.TotalMilliseconds / 3, 1, int.MaxValue)));
        try
        {
            while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false))
            {
                if (_storageProvider is ILeaseBatchStorage batch)
                {
                    if (_leasedMessages.IsEmpty) continue;
                    foreach (var chunk in _leasedMessages.Values.Where(m => m.LeaseId != null).Chunk(100))
                    {
                        token.ThrowIfCancellationRequested();
                        try
                        {
                            var retained = await batch.ApplyAsync(LeaseOperation.Renew, chunk, token).ConfigureAwait(false);
                            foreach (var m in chunk)
                                if (!retained.Contains(new(m.Id, m.LeaseId!)))
                                    if (_leasedMessages.TryRemove((m.Id, m.LeaseId), out _))
                                        LightMQMetrics.Lost.Add(1, LightMQMetrics.Topic(options.Topic));
                        }
                        catch (Exception ex) when (!token.IsCancellationRequested)
                        {
                            LightMQMetrics.RenewFailure.Add(chunk.Length, LightMQMetrics.Topic(options.Topic));
                            _logger.LogWarning(ex, "批量续租失败，将在下轮重试：{Topic}", options.Topic);
                        }
                    }
                    continue;
                }
                foreach (var (key, message) in _leasedMessages)
                {
                    token.ThrowIfCancellationRequested();
                    if (message.LeaseId == null) continue;
                    try
                    {
                        if (!await storage.RenewLeaseAsync(message, token).ConfigureAwait(false))
                            if (_leasedMessages.TryRemove(key, out _)) LightMQMetrics.Lost.Add(1, LightMQMetrics.Topic(options.Topic));
                    }
                    catch (Exception ex) when (!token.IsCancellationRequested)
                    {
                        LightMQMetrics.RenewFailure.Add(1, LightMQMetrics.Topic(options.Topic));
                        _logger.LogWarning(ex, "续租失败，将在下一周期重试：{Topic}/{Id}", options.Topic, message.Id);
                    }
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
    }

    private async Task ConsumeMessageAsync(Message message, CancellationToken stoppingToken)
    {
        var options = _consumerInfo!.ConsumerOptions;
        try
        {
            message.Status = MessageStatus.Processing;
            TracingBefore(message);
            ConsumeResult result;
            var tag = LightMQMetrics.Topic(message.Topic);
            var started = Stopwatch.GetTimestamp();
            LightMQMetrics.Active.Add(1, tag);
            try
            {
                using var scope = _serviceProvider.CreateScope();
                var consumer = (IMessageConsumer)scope.ServiceProvider.GetRequiredService(_consumerInfo.ConsumerType);
                if (message.RetryCount > 0)
                    _logger.LogInformation($"第{message.RetryCount + 1}次重试消息{message.Id}");
                result = await consumer.ConsumeAsync(message.Data, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                await _settlement.WriteAsync(message, LeaseOperation.Reset).ConfigureAwait(false);
                return;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, $"{options.Topic}消费消息异常");
                result = ConsumeResult.FailResult();
            }

            finally
            {
                LightMQMetrics.Active.Add(-1, tag);
                LightMQMetrics.Consume.Record(Stopwatch.GetElapsedTime(started).TotalSeconds, tag);
            }

            if (result.Requeue)
                await _settlement.WriteAsync(message, LeaseOperation.Requeue).ConfigureAwait(false);
            else if (result.IsSuccess)
                await _settlement.WriteAsync(message, LeaseOperation.Ack).ConfigureAwait(false);
            else if (message.RetryCount < options.RetryCount)
            {
                message.RetryCount++;
                message.ExecutableTime = DateTime.Now.Add(RetryDelay(options, message.RetryCount));
                await _settlement.WriteAsync(message, LeaseOperation.Retry).ConfigureAwait(false);
            }
            else
                await _settlement.WriteAsync(message, LeaseOperation.Nack).ConfigureAwait(false);
        }
        finally
        {
            TracingAfter(message);
        }
    }

    internal static TimeSpan RetryDelay(ConsumerOptions options, int attempt)
    {
        if (!options.UseExponentialRetry) return options.RetryInterval;
        var ms = options.RetryInterval.TotalMilliseconds * Math.Pow(2, Math.Clamp(attempt - 1, 0, 30));
        return TimeSpan.FromMilliseconds(Math.Clamp(ms * (0.8 + Random.Shared.NextDouble() * 0.4),
            0, Math.Max(0, options.MaxRetryInterval.TotalMilliseconds)));
    }

    private async Task<List<Message>> PollNewMessagesAsync(int count, CancellationToken stoppingToken)
    {
        var topic = _consumerInfo!.ConsumerOptions.Topic;
        List<Message> messages;

        // 开启了随机队列，且上一个消息的队列名不是空
        if (_consumerInfo.ConsumerOptions.EnableRandomQueue)
        {
            if (_storageProvider is IRandomQueueStorage random)
            {
                messages = await random.ClaimRandomAsync(topic, _lastQueue, count, stoppingToken).ConfigureAwait(false);
                if (messages.Count > 0) _lastQueue = messages[^1].Queue;
                return messages;
            }
            var allQueues = await _storageProvider.PollAllQueuesAsync(topic, stoppingToken).ConfigureAwait(false);
            if (allQueues.Any() == false)
                messages = await _storageProvider.PollNewMessagesAsync(topic, count, stoppingToken).ConfigureAwait(false);
            else if (allQueues.Count() == 1)
                messages = await _storageProvider.PollNewMessagesAsync(topic, allQueues[0], count, stoppingToken).ConfigureAwait(false);
            else
            {
                var queues = new List<string?>(allQueues);
                if (queues.Contains(_lastQueue))
                    queues.Remove(_lastQueue);

                var queue = GetRandomQueue(queues);
                messages = await _storageProvider.PollNewMessagesAsync(topic, queue, count, stoppingToken).ConfigureAwait(false);
            }

            if (messages.Count > 0)
                _lastQueue = messages[^1].Queue;
        }
        // 没有开启随机队列
        else
            messages = await _storageProvider.PollNewMessagesAsync(topic, count, stoppingToken).ConfigureAwait(false);

        return messages;
    }

    /// <summary>
    /// 任务退出时，将已领取但未完成处理的消息重置为等待消费
    /// </summary>
    private async Task ResetLeasedMessagesAsync()
    {
        if (_leasedMessages.IsEmpty)
            return;

        foreach (var message in _leasedMessages.Values)
        {
            try
            {
                _logger.LogInformation($"当前消息[ID={message.Id},Topic={message.Topic}]重置消息状态为等待消费");
                await _settlement.WriteAsync(message, LeaseOperation.Reset).ConfigureAwait(false);
                _logger.LogInformation($"当前消息[ID={message.Id},Topic={message.Topic}]重置消息状态为等待消费成功");
            }
            catch (Exception e)
            {
                _logger.LogError(e, "重置消息状态出现异常");
            }
            finally
            {
                _leasedMessages.TryRemove((message.Id, message.LeaseId), out _);
            }
        }
    }

    private static string? GetRandomQueue(List<string?> allQueues)
    {
        int index = Random.Shared.Next(allQueues.Count);
        return allQueues[index];
    }
    #region Tracing

    private static void TracingBefore(Message message)
    {
        if (_diagnosticListener.IsEnabled(DiagnosticsListenserNames.BeforeConsume))
        {
            _diagnosticListener.Write(DiagnosticsListenserNames.BeforeConsume, message);
        }
    }

    private static void TracingAfter(Message message)
    {
        if (_diagnosticListener.IsEnabled(DiagnosticsListenserNames.AfterConsume))
        {
            _diagnosticListener.Write(DiagnosticsListenserNames.AfterConsume, message);
        }
    }

    #endregion
}