using Confluent.Kafka;

namespace KafkaDotNet.Consumer.PartitionCommitter;

public interface IConsumerCommitter<TKey, TValue>
{
    void Commit(ConsumeResult<TKey, TValue> result);
}