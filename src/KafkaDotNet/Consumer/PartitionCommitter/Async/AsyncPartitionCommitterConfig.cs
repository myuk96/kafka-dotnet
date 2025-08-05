namespace KafkaDotNet.Consumer.PartitionCommitter.Async;

public class AsyncPartitionCommitterConfig : CommitterConfiguration
{
    public required int MaxItems { get; init; }
    public required TimeSpan Linger { get; init; }
}