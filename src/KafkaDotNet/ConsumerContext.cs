namespace KafkaDotNet;

public class ConsumeContext<TKey, TValue>
{
    public required TKey Key { get; init; }
    
    public required TValue Value { get; init; }
}