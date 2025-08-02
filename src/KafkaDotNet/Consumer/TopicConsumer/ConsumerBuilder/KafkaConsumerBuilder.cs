using Confluent.Kafka;

namespace KafkaDotNet.Consumer.TopicConsumer.ConsumerBuilder;

public class KafkaConsumerBuilder<TKey, TValue>(ConsumerConfig consumerConfig) : IConsumerBuilder<TKey, TValue>
{
    private readonly ConsumerBuilder<TKey, TValue> _consumerBuilder = new(consumerConfig);

    public IConsumer<TKey, TValue> Build() => _consumerBuilder.Build();

    public IConsumerBuilder<TKey, TValue> SetValueDeserializer(IDeserializer<TValue> deserializer)
    {
        _consumerBuilder.SetValueDeserializer(deserializer);
        return this;
    }

    public IConsumerBuilder<TKey, TValue> SetPartitionsAssignedHandler(Action<IConsumer<TKey, TValue>, List<TopicPartition>> partitionAssignmentHandler)
    {
        _consumerBuilder.SetPartitionsAssignedHandler(partitionAssignmentHandler);
        return this;
    }

    public IConsumerBuilder<TKey, TValue> SetPartitionsLostHandler(Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>> partitionsLostHandler)
    {
        _consumerBuilder.SetPartitionsLostHandler(partitionsLostHandler);
        return this;
    }

    public IConsumerBuilder<TKey, TValue> SetPartitionsRevokedHandler(Action<IConsumer<TKey, TValue>, List<TopicPartitionOffset>> partitionsRevokedHandler)
    {
        _consumerBuilder.SetPartitionsRevokedHandler(partitionsRevokedHandler);
        return this;
    }

    public IConsumerBuilder<TKey, TValue> SetStatisticsHandler(Action<IConsumer<TKey, TValue>, string> statisticsHandler)
    {
        _consumerBuilder.SetStatisticsHandler(statisticsHandler);
        return this;
    }

    public IConsumerBuilder<TKey, TValue> SetKeyDeserializer(IDeserializer<TKey> deserializer)
    {
        _consumerBuilder.SetKeyDeserializer(deserializer);
        return this;
    }
}