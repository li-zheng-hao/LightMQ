using LightMQ.BackgroundService;
using LightMQ.Internal;
using LightMQ.Options;
using LightMQ.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace LightMQ;

public class DispatcherService : Microsoft.Extensions.Hosting.BackgroundService
{
    private readonly ILogger<DispatcherService> _logger;
    private readonly IServiceProvider _serviceProvider;
    private readonly IStorageProvider _storageProvider;
    private readonly IOptions<LightMQOptions> _options;
    private readonly IConsumerProvider _consumerProvider;

    protected List<IPollMessageTask> _tasks;
    private readonly IEnumerable<IBackgroundService> _backgroundServices;
    private readonly List<Task> _runningTasks = new();

    public DispatcherService(
        ILogger<DispatcherService> logger,
        IServiceProvider serviceProvider,
        IStorageProvider storageProvider,
        IOptions<LightMQOptions> options,
        IConsumerProvider consumerProvider,
        IEnumerable<IBackgroundService> backgroundServices
    )
    {
        _logger = logger;
        _serviceProvider = serviceProvider;
        _storageProvider = storageProvider;
        _options = options;
        _consumerProvider = consumerProvider;
        _tasks = new();
        _backgroundServices = backgroundServices;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            await Task.Yield();
            
            _logger.LogInformation("LightMQ服务启动");

            await _storageProvider.InitTables(stoppingToken);
            
            _consumerProvider.ScanConsumers();
            
            if (_consumerProvider.GetConsumerInfos().Count == 0)
            {
                _logger.LogInformation("没有扫描到消费者");
            }

            StartPollMessageTasks(stoppingToken);

            StartBackgroundServices(stoppingToken);

            await Task.Delay(Timeout.Infinite, stoppingToken);
        }
        catch (OperationCanceledException)
        {
            await Cancel();
        }
        catch (Exception e)
        {
            _logger.LogError(e, "LightMQ消费消息出现异常");
            throw;
        }
    }

    private void StartBackgroundServices(CancellationToken cancelToken)
    {
        foreach (var task in _backgroundServices)
        {
            _runningTasks.Add(ObserveAsync(task.ExecuteAsync(cancelToken), cancelToken));
        }
    }

    private void StartPollMessageTasks(CancellationToken cancellationToken)
    {
        foreach (var consumer in _consumerProvider.GetConsumerInfos())
        {
            // 每个消费者只启动一个轮询任务，内部通过 Channel 按 ParallelNum 并发分发，
            // 避免每个并发任务各自轮询一次数据库
            var scheduleConsumeTask = _serviceProvider.GetRequiredService<IPollMessageTask>();
            _tasks.Add(scheduleConsumeTask);
            _runningTasks.Add(ObserveAsync(scheduleConsumeTask.RunAsync(consumer, cancellationToken), cancellationToken));
        }
    }

    private async Task ObserveAsync(Task task, CancellationToken stoppingToken)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        catch (Exception ex)
        {
            _logger.LogError(ex, "LightMQ后台任务异常退出");
        }
    }

    private async Task Cancel()
    {
        try
        {
            using var tokenSource = new CancellationTokenSource();
            tokenSource.CancelAfter(_options.Value.ExitTimeOut);
            var completion = Task.WhenAll(_runningTasks);
            while (true)
            {
                tokenSource.Token.ThrowIfCancellationRequested();

                if (_tasks.All(it => !it.IsRunning))
                {
                    await completion.WaitAsync(tokenSource.Token);
                    break;
                }

                var topics = _tasks
                    .Where(it => it.IsRunning)
                    .Select(it => it.GetConsumerInfo()!.ConsumerOptions.Topic);
                _logger.LogWarning(
                    $"主题：{string.Join(",", topics)}的消费者还在运行中，等待结束..."
                );
                await Task.Delay(1000, tokenSource.Token);
            }
        }
        catch (Exception)
        {
            _logger.LogInformation("LightMQ等待退出超时，强制退出");
        }
        finally
        {
            _logger.LogInformation("LightMQ服务停止");
        }

    }
}
