using LightMQ.Diagnostics;

namespace OpenTelemetry.Metrics;

public static class MeterProviderBuilderExtensions
{
    /// <summary>订阅 LightMQ 的消费、轮询、消息状态回写和租约指标。</summary>
    public static MeterProviderBuilder AddLightMQInstrumentation(this MeterProviderBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddMeter(LightMQMetrics.MeterName);
    }
}
