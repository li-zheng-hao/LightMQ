using LightMQ.Transport;

namespace LightMQ.Storage;

public enum LeaseOperation { Renew, Ack, Nack, Retry, Requeue, Reset }

public readonly record struct LeaseKey(string Id, string LeaseId);

/// <summary>同一 Topic 内按 Id + LeaseId 原子回写。只返回成功的领取标识，存储故障必须抛出异常。</summary>
public interface ILeaseBatchStorage
{
    Task<HashSet<LeaseKey>> ApplyAsync(LeaseOperation operation, IReadOnlyList<Message> messages,
        CancellationToken cancellationToken = default);
}

public interface IRandomQueueStorage
{
    Task<List<Message>> ClaimRandomAsync(string topic, string? previous, int count, CancellationToken token);
}
