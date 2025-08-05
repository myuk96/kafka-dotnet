using Confluent.Kafka;

namespace KafkaDotNet.Consumer.PartitionCommitter;

public class KafkaClientConsumerCommitter<TKey, TValue>(IConsumer<TKey, TValue> consumer)
    : IConsumerCommitter<TKey, TValue>
{
    public void Commit(ConsumeResult<TKey, TValue> result) => consumer.Commit(result);
}