using Confluent.Kafka;
using KafkaDotNet.Consumer.TopicConsumer.Interceptors;

namespace KafkaDotNet.Consumer.TopicConsumer;

public class TopicConsumerConfiguration<TKey, TValue>
{
    public required IPartitionsAssignedHandler? PartitionsAssignedHandler { get; init; }
    public required IPartitionsDeAssignedHandler? PartitionsDeAssignedHandler { get; init; }
    public required string[] Topics { get; init; }
    public required ConsumerConfig KafkaConsumerConfig { get; init; }
    public required IDeserializer<TKey> KeyDeserializer { get; init; }
    public required IDeserializer<TValue> ValueDeserializer { get; init; }
    public required int PrefetchCountPerPartition { get; init; }
    public required IHeadersDeserializer HeadersDeserializer { get; init; }
    public required int[]? Partitions { get; init; }
}