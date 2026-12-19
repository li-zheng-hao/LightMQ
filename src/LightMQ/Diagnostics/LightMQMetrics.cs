using System.Diagnostics.Metrics;

namespace LightMQ.Diagnostics;

public static class LightMQMetrics
{
    public const string MeterName = "LightMQ";
    private static readonly Meter Meter = new(MeterName);
    internal static readonly Counter<long> Poll = Meter.CreateCounter<long>("lightmq.poll.count");
    internal static readonly Counter<long> Empty = Meter.CreateCounter<long>("lightmq.poll.empty");
    internal static readonly Counter<long> PollFailure = Meter.CreateCounter<long>("lightmq.poll.failure");
    internal static readonly Histogram<long> Batch = Meter.CreateHistogram<long>("lightmq.poll.batch_size", "{message}");
    internal static readonly UpDownCounter<long> Depth = Meter.CreateUpDownCounter<long>("lightmq.channel.depth");
    internal static readonly UpDownCounter<long> Active = Meter.CreateUpDownCounter<long>("lightmq.consume.active");
    internal static readonly Histogram<double> Wait = Meter.CreateHistogram<double>("lightmq.message.wait_duration", "s");
    internal static readonly Histogram<double> Consume = Meter.CreateHistogram<double>("lightmq.consume.duration", "s");
    internal static readonly Histogram<double> Ack = Meter.CreateHistogram<double>("lightmq.ack.duration", "s");
    internal static readonly Counter<long> AckFailure = Meter.CreateCounter<long>("lightmq.ack.failure");
    internal static readonly Counter<long> RenewFailure = Meter.CreateCounter<long>("lightmq.lease.renew_failure");
    internal static readonly Counter<long> Lost = Meter.CreateCounter<long>("lightmq.lease.lost");
    internal static KeyValuePair<string, object?> Topic(string topic) => new("topic", topic);
}
