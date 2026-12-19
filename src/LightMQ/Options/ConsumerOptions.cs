namespace LightMQ.Options;

public class ConsumerOptions
{
    /// <summary>
    /// 主题
    /// </summary>
    public string Topic { get; set; }

    /// <summary>
    /// 开启随机队列消费
    /// </summary>
    public bool EnableRandomQueue { get; set; }

    /// <summary>
    /// 拉取间隔
    /// </summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(2);

    /// <summary>
    /// 重试次数(不包括第一次执行)
    /// </summary>
    public int RetryCount { get; set; } = 0;

    /// <summary>
    /// 重试间隔
    /// </summary>
    public TimeSpan RetryInterval { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// 并发数量
    /// </summary>
    public int ParallelNum { get; set; }

    /// <summary>本地等待缓冲容量，未设置时等于并发数。</summary>
    public int? PrefetchCount { get; set; }

    /// <summary>单次领取上限。</summary>
    public int PollBatchCount { get; set; } = 20;

    /// <summary>缓冲剩余条数降至该值时补货。默认只要有可用位置就补货。</summary>
    public int? RefillThreshold { get; set; }

    /// <summary>
    /// 消费超时重置时间间隔（按最近领取或续租时间计算） null则不重置
    /// </summary>
    public TimeSpan? ResetInterval { get; set; }

    /// <summary>启用带抖动的指数退避；默认保留固定业务重试间隔。</summary>
    public bool UseExponentialRetry { get; set; }
    public TimeSpan MaxRetryInterval { get; set; } = TimeSpan.FromMinutes(5);
}
