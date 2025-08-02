using Confluent.Kafka;

namespace KafkaDotNet.Consumer.TopicConsumer.ConsumerBuilder;

public interface IConsumerBuilder<TKey, TValue>
{
    IConsumer<TKey, TValue> Build();
    
    IConsumerBuilder<TKey, TValue> SetValueDeserializer(IDeserializer<TValue> deserializer);

    IConsumerBuilder<TKey, TValue> SetPartitionsAssignedHandler(
        Action<IConsumer<TKey, TValue>, List<TopicPartition>> partitionAssignmentHandler);

    IConsumerBuilder<TKey, TValue> SetPartitionsLostHandler(
        Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>> partitionsLostHandler);

    IConsumerBuilder<TKey, TValue> SetPartitionsRevokedHandler(
        Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>> partitionsRevokedHandler);

    IConsumerBuilder<TKey, TValue> SetStatisticsHandler(
        Action<IConsumer<TKey, TValue>, string> statisticsHandler);

    IConsumerBuilder<TKey, TValue> SetKeyDeserializer(IDeserializer<TKey> deserializer);
}