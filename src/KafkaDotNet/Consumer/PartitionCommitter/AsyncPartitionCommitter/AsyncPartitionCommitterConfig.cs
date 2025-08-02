namespace KafkaDotNet.Consumer.PartitionCommitter.AsyncPartitionCommitter;

public class AsyncPartitionCommitterConfig : CommitterConfiguration
{
    public required int MaxItems { get; init; }
    public required TimeSpan Linger { get; init; }
}