namespace LightMQ.Storage;

/// <summary>可选的存储通知。信号只用于提前结束空闲等待，消息仍须通过存储原子领取。</summary>
public interface IMessageWakeupSource
{
    Task<IMessageWakeup?> SubscribeAsync(string topic, CancellationToken token);
}

public interface IMessageWakeup : IAsyncDisposable
{
    Task WaitAsync(CancellationToken token);
}
