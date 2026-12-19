namespace LightMQ.Storage.Redis;

public class RedisOptions
{
    /// <summary>可选的共享连接，生命周期由调用方维护。</summary>
    public StackExchange.Redis.IConnectionMultiplexer? Connection { get; set; }

    /// <summary>所有发布端和消费端需使用一致配置。关闭时仍按 PollInterval 轮询。</summary>
    public bool EnableNotifications { get; set; }
    public TimeSpan NotificationFallbackInterval { get; set; } = TimeSpan.FromSeconds(30);
    public TimeSpan NotificationJitter { get; set; } = TimeSpan.FromMilliseconds(100);

    public string ConnectionString { get; set; } = "localhost:6379";

    public string KeyPrefix { get; set; } = "lightmq";
}