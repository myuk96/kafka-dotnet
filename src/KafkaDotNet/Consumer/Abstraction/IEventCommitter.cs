using Confluent.Kafka;
using KafkaDotNet.Consumer.PartitionCommitter;

namespace KafkaDotNet.Consumer.Abstraction;

public interface IEventCommitter<TKey, TValue>
{
    ValueTask CommitAsync(CommittedItem<TKey, TValue> item, CancellationToken ct);
}