namespace KafkaDotNet.Consumer.Abstraction;

public interface IBatchEventHandler<TKey, TValue>
{
    Task HandleAsync(ConsumeContext<TKey, TValue>[] values, CancellationToken ct);
}