using Confluent.Kafka;

namespace KafkaDotNet.Consumer.PartitionConsumer.VirtualPartitions;

public class VirtualPartitionsConsumerConfig<TKey, TValue>
{
    public required int VirtualPartitions { get; init; }
    public required int MaxOffset { get; init; }
    public required int PrefetchCount { get; init; }
    public required Func<ConsumeResult<TKey, TValue>, int> Partitioner { get; init; }
}