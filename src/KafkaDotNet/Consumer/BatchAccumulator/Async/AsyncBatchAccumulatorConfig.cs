namespace KafkaDotNet.Consumer.BatchAccumulator.Async;

public class AsyncBatchAccumulatorConfig
{
    public required int MaxItems { get; init; }
    public required TimeSpan Linger { get; init; }
}