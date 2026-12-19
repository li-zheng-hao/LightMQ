# LightMQ

[English](README.md) | [中文](./README_CN.md)

## 介绍

基于数据库的消息队列，目前支持的数据库：

1. MongoDB
2. SqlServer
3. Sqlite
4. Redis

特性：

1. 支持重试
2. 支持多队列
3. 支持并发消费
4. 支持opentelemetry

## 使用方式

初始化：

```c#

serviceCollection.AddLightMQ(it =>
{
    // it.UseSqlServer("Data Source=.;Initial Catalog=Test;User ID=sa;Password=Abc12345;");
    it.UseMongoDB("mongodb://localhost:27017","Test");
});

```

新增消费者：

```c#
public class Test2Consumer:IMessageConsumer
{

    public ConsumerOptions GetOptions()
    {
        return new ConsumerOptions()
        {
            ParallelNum = 1,
            Topic = "test"
        };
    }

    public async Task<bool> ConsumeAsync(string message, CancellationToken cancellationToken)
    {
        Console.WriteLine("消费消息"+message);
        await Task.Delay(2_000,cancellationToken);
        return true;
    }

  
}
```

注册消费者：

```C#
builder.Services.AddScoped<TestConsumer>();
```

## 消费者配置

```c#
public class ConsumerOptions
{
    /// <summary>
    /// 主题
    /// </summary>
    public string Topic { get; set; }
    
    /// <summary>
    /// 开启随机队列消费
    /// </summary>
    public bool EnableRandomQueue {get;set;}
    
    /// <summary>
    /// 拉取间隔
    /// </summary>
    public TimeSpan PollInterval { get; set; }=TimeSpan.FromSeconds(2);

    /// <summary>
    /// 重试次数(不包括第一次执行)
    /// </summary>
    public int RetryCount { get; set; } = 0;

    /// <summary>
    /// 重试间隔
    /// </summary>
    public TimeSpan RetryInterval { get; set; }=TimeSpan.FromSeconds(5);
    
    /// <summary>
    /// 并发数量
    /// </summary>
    public int ParallelNum { get; set; }
}
```

更多可以查看Sample示例

## 开发工具

![JetBrains](https://resources.jetbrains.com/storage/products/company/brand/logos/Rider_icon.png)



## Redis 通知与 OpenTelemetry 指标

Redis 通知默认关闭。发布端、消费端使用相同的 KeyPrefix 和 Redis 数据库，均在原有 `UseRedis` 注册之外增加：

```csharp
using LightMQ.Storage.Redis;

services.Configure<RedisOptions>(options =>
{
    options.EnableNotifications = true;
    options.NotificationFallbackInterval = TimeSpan.FromSeconds(30);
    options.NotificationJitter = TimeSpan.FromMilliseconds(100);
});
```

订阅按 Topic 隔离。发布、重试、重新入队、超时恢复会发出唤醒提示，消息仍通过原子领取获取。订阅失败时使用原有轮询并稍后重订；通知丢失时按兜底间隔检查。空查询发现延迟消息时，按最早可执行时间提前检查。Redis 需允许相应频道的 PUBLISH 和 SUBSCRIBE。滚动升级时建议先升级发布端，最后开启消费端通知。

安装项目对应版本的 `LightMQ.OpenTelemetry` 后，在已有的 OpenTelemetry 配置中注册：

```csharp
using OpenTelemetry.Metrics;

services.AddOpenTelemetry().WithMetrics(metrics => metrics.AddLightMQInstrumentation());
```

`AddOpenTelemetry` 由应用的 `OpenTelemetry.Extensions.Hosting` 提供；沿用应用的指标导出器。也可以在现有 MeterProvider 上调用 `AddMeter("LightMQ")`。Trace 注册与 Metrics 相互独立。

所有指标使用 `topic` 标签。`lightmq.poll.count`、`lightmq.poll.empty`、`lightmq.poll.failure` 分别统计拉取尝试、空结果和拉取故障；`lightmq.poll.batch_size` 是返回条数分布，包含空批。`lightmq.channel.depth`、`lightmq.consume.active` 分别表示本地排队数和执行数。`lightmq.message.wait_duration` 记录本地预取后等待时间，不含存储中的积压时间；`lightmq.consume.duration` 记录业务处理耗时；`lightmq.ack.duration` 包含 ACK 等待批次和重试的时间，时长单位均为秒。`lightmq.ack.failure` 统计最终异常或未确认回执；`lightmq.lease.renew_failure` 按受影响消息数统计续租异常；`lightmq.lease.lost` 统计续租发现的所有权失效。
