using Confluent.Kafka;

namespace KafkaDotNet.Consumer.TopicConsumer.Interceptors;

public interface IPartitionsDeAssignedHandler
{
    // NOTE: It blocks the consumption flow
    Task HandleAsync(IEnumerable<TopicPartition> partition);
}