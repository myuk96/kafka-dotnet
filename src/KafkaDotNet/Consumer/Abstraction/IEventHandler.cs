namespace KafkaDotNet.Consumer.Abstraction;

public interface IEventHandler<TKey, TValue>
{ 
    Task HandleAsync(ConsumeContext<TKey, TValue> value, CancellationToken ct);
}