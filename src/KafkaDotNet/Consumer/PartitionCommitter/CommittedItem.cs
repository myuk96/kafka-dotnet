using Confluent.Kafka;

namespace KafkaDotNet.Consumer.PartitionCommitter;

public readonly struct CommittedItem<TKey, TValue>(Kind kind, ConsumeResult<TKey, TValue> item)
{
    public Kind Kind { get; } = kind;
    public ConsumeResult<TKey, TValue> Item { get; } = item;
}

public enum Kind
{
    Before,
    After
}