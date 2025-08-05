using KafkaDotNet.Consumer.Abstraction;

namespace KafkaDotNet.Consumer;

public class EventHandler<TKey, TValue> : IEventHandler<TKey, TValue>
{
    public Task HandleAsync(ConsumeContext<TKey, TValue> value, CancellationToken ct)
    {
        return Task.CompletedTask;
    }
}