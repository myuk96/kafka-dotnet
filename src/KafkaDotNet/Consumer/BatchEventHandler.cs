using KafkaDotNet.Consumer.Abstraction;

namespace KafkaDotNet.Consumer;

public class BatchEventHandler<TKey, TValue> : IBatchEventHandler<TKey, TValue>
{
    public Task HandleAsync(ConsumeContext<TKey, TValue>[] items, CancellationToken ct)
    {
        return Task.CompletedTask;
    }
}