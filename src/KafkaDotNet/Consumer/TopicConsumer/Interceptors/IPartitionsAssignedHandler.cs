using Confluent.Kafka;

namespace KafkaDotNet.Consumer.TopicConsumer.Interceptors;

public interface IPartitionsAssignedHandler
{ 
    // NOTE: It blocks the consumption flow
    Task HandleAsync(IEnumerable<TopicPartition> partitions);
}