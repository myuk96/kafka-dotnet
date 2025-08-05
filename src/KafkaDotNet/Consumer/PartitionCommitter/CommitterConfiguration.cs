using KafkaDotNet.Consumer.PartitionCommitter.Interceptors;

namespace KafkaDotNet.Consumer.PartitionCommitter;

public class CommitterConfiguration
{
    public IBeforeCommitHandler? OnCommitHandler { get; init; }
}