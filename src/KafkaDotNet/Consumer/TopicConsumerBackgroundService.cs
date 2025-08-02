using Confluent.Kafka;
using KafkaDotNet.Consumer.BatchAccumulator.Async;
using KafkaDotNet.Consumer.PartitionCommitter.AsyncPartitionCommitter;
using KafkaDotNet.Consumer.TopicConsumer;
using KafkaDotNet.Consumer.TopicConsumer.ConsumerBuilder;
using KafkaDotNet.Consumer.TopicConsumer.Interceptors;
using KafkaDotNet.Workers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace KafkaDotNet.Consumer;

public class TopicConsumerBackgroundService<TKey, TValue> : BackgroundService where TValue : class
{
    private readonly string _topicName;
    private readonly ILogger<TopicConsumerBackgroundService<TKey, TValue>> _logger;
    private readonly TimeSpan _delayBetweenConsumerLaunch = TimeSpan.FromSeconds(20);
    private readonly Func<AsyncTopicConsumer<TKey, TValue>> _topicConsumerFactory;

    public TopicConsumerBackgroundService(string topicName, ConsumerConfig config, IDeserializer<TKey> keyDeserializer,
        IDeserializer<TValue> valueDeserializer, int prefetchCountPerPartition, IServiceProvider sp,
        ILogger<TopicConsumerBackgroundService<TKey, TValue>> logger, AsyncBatchAccumulatorConfig asyncBatchConfig,
        AsyncPartitionCommitterConfig committerConfiguration, IPartitionsAssignedHandler partitionsAssignedHandler,
        IPartitionsDeAssignedHandler partitionsDeAssignedHandler, IHeadersDeserializer headersDeserializer,
        int[] partitions)
    {
        _topicName = topicName;
        _logger = logger;


        _topicConsumerFactory = () =>
        {
            var workersFactory = new WorkersFactory();
            return new AsyncTopicConsumer<TKey, TValue>("", new()
                {
                    Topics = [_topicName],
                    HeadersDeserializer = headersDeserializer,
                    KafkaConsumerConfig = config,
                    KeyDeserializer = keyDeserializer,
                    PartitionsAssignedHandler = partitionsAssignedHandler,
                    PartitionsDeAssignedHandler = partitionsDeAssignedHandler,
                    PrefetchCountPerPartition = prefetchCountPerPartition,
                    ValueDeserializer = valueDeserializer,
                    Partitions = partitions
                },
                new KafkaConsumerBuilder<TKey, TValue>(config),
                async (topicPartition, commiter) => await workersFactory.CreateAsync(() => new PartitionConsumer.PartitionConsumer<TKey, TValue>(
                    topicPartition.Partition, topicPartition.Topic, asyncBatchConfig,
                    new AsyncPartitionEventCommitter<TKey, TValue>(commiter, topicPartition.Partition, committerConfiguration,
                        sp.GetRequiredService<ILogger<AsyncPartitionEventCommitter<TKey, TValue>>>(), topicName),
                    headersDeserializer,
                    prefetchCountPerPartition,
                    new EventHandler<TKey, TValue>(),
                    new BatchEventHandler<TKey, TValue>(),
                    sp.GetRequiredService<ILogger<PartitionConsumer.PartitionConsumer<TKey, TValue>>>())),
                sp.GetRequiredService<ILogger<AsyncTopicConsumer<TKey, TValue>>>());
        };
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            _logger.LogDebug("Kafka consumer background service starting {topic}", _topicName);

            try
            {
                var consumer = _topicConsumerFactory();
                await consumer.StartConsumingAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
            {
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Kafka consumer background service failed {topic}", _topicName);
            }
            finally
            {
               if (!stoppingToken.IsCancellationRequested)
                    await Task.Delay(_delayBetweenConsumerLaunch, stoppingToken);
            }
        }
    }
}