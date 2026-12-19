using LightMQ.Internal;
using LightMQ.Options;
using LightMQ.Storage;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LightMQ.BackgroundService;

public class ResetMessageBackgroundService : IBackgroundService
{
    private readonly ILogger<ResetMessageBackgroundService> _logger;
    private readonly IStorageProvider _storageProvider;
    private readonly IOptions<LightMQOptions> _options;
    private readonly IConsumerProvider _consumerProvider;

    public ResetMessageBackgroundService(
        ILogger<ResetMessageBackgroundService> logger,
        IStorageProvider storageProvider,
        IOptions<LightMQOptions> options,
        IConsumerProvider consumerProvider
    )
    {
        _logger = logger;
        _storageProvider = storageProvider;
        _options = options;
        this._consumerProvider = consumerProvider;
    }

    public async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var topics = _consumerProvider.GetConsumerInfos().Select(c => c.ConsumerOptions)
            .Where(c => c.ResetInterval > TimeSpan.Zero).DistinctBy(c => c.Topic).ToArray();
        if (topics.Length == 0)
        {
            _logger.LogDebug("所有消费者都没有配置重置时间间隔，不重置超时消息");
            return;
        }
        var interval = _options.Value.ResetOutOfDateInterval;
        if (interval <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(interval));
        var failures = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            var failed = false;
            try
            {
                if (await _storageProvider.TryAcquireResetLeaseAsync(interval, stoppingToken))
                {
                    foreach (var topic in topics)
                    {
                        stoppingToken.ThrowIfCancellationRequested();
                        try
                        {
                            await _storageProvider.ResetOutOfDateMessagesAsync(topic.Topic,
                                DateTime.Now.Subtract(topic.ResetInterval!.Value), stoppingToken);
                        }
                        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                        {
                            failed = true;
                            _logger.LogError(ex, "重置超时消息失败：{Topic}", topic.Topic);
                        }
                    }
                    if (!failed) _logger.LogDebug("重置超时消息状态完成");
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                failed = true;
                _logger.LogError(ex, "重置扫描失败，稍后重试");
            }
            failures = failed ? Math.Min(8, failures + 1) : 0;
            var delay = failed ? TimeSpan.FromMilliseconds(Math.Min(300000,
                Math.Max(100, interval.TotalMilliseconds) * (1 << (failures - 1)) * (1 + Random.Shared.NextDouble() * 0.2))) : interval;
            try { await Task.Delay(delay, stoppingToken); }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
        }
    }
}
