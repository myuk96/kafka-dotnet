namespace KafkaDotNet.Consumer.PartitionCommitter.Interceptors;

public interface IBeforeCommitHandler
{
    public Task HandleAsync(CancellationToken ct);
}