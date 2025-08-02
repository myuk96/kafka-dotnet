using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;
using KafkaDotNet.Consumer.PartitionCommitter;
using KafkaDotNet.Consumer.TopicConsumer.ConsumerBuilder;
using KafkaDotNet.Workers.Abstractions;
using Microsoft.Extensions.Logging;

namespace KafkaDotNet.Consumer.TopicConsumer;

public class AsyncTopicConsumer<TKey, TValue> where TValue : class
{
    private readonly IConsumer<TKey, TValue> _consumer;
    
    private readonly ConcurrentDictionary<TopicPartition, 
        IMessageBoxWorker<ConsumeResult<TKey, TValue>>> _partitionConsumers = new();

    private readonly string _consumerName;
    private readonly ILogger<AsyncTopicConsumer<TKey, TValue>> _logger;
    private readonly TopicConsumerConfiguration<TKey, TValue> _consumerConfiguration;
    private readonly Func<TopicPartition, IConsumerCommitter<TKey, TValue>,
        ValueTask<IMessageBoxWorker<ConsumeResult<TKey, TValue>>>> _partitionConsumerFactory;
    private readonly CancellationTokenSource _shutdownCancellationTokenSource = new();

    public AsyncTopicConsumer(
        string consumerName,
        TopicConsumerConfiguration<TKey, TValue> consumerConfiguration,
        IConsumerBuilder<TKey, TValue> consumerBuilder,
        Func<TopicPartition, IConsumerCommitter<TKey, TValue>, ValueTask<IMessageBoxWorker<ConsumeResult<TKey, TValue>>>> partitionConsumerFactory,
        ILogger<AsyncTopicConsumer<TKey, TValue>> logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
        ArgumentNullException.ThrowIfNull(consumerBuilder);
        
        _consumerName = consumerName;
        _logger = logger;
        _consumerConfiguration = consumerConfiguration;
        _partitionConsumerFactory = partitionConsumerFactory;

        var config = consumerConfiguration.KafkaConsumerConfig;
        config.StatisticsIntervalMs ??= (int)TimeSpan.FromSeconds(30).TotalMilliseconds;

        var builder = consumerBuilder
            .SetValueDeserializer(consumerConfiguration.ValueDeserializer)
            .SetPartitionsAssignedHandler(PartitionsAssignedHandler)
            .SetPartitionsLostHandler(PartitionsLostHandler)
            .SetPartitionsRevokedHandler(PartitionsRevokedHandler)
            .SetStatisticsHandler(StatisticsHandler);
        
        if (typeof(TKey) != typeof(Ignore))
            builder = consumerBuilder.SetKeyDeserializer(consumerConfiguration.KeyDeserializer);

        _consumer = builder.Build();
    }

    public Task StartConsumingAsync(CancellationToken ct)
    {
        return Task.Factory.StartNew(() =>
        {
            _logger.LogInformation("Start consumption.. {consumerName}", _consumerName);

            var combinedCt =
                CancellationTokenSource.CreateLinkedTokenSource(ct, _shutdownCancellationTokenSource.Token);

            try
            {
                if (_consumerConfiguration.Partitions is not null)
                {
                    _consumer.Assign(_consumerConfiguration.Partitions.SelectMany(p =>
                        _consumerConfiguration.Topics.Select(t => new TopicPartition(t, p))
                    ));

                    PartitionsAssignedHandler(_consumer, _consumerConfiguration.Partitions.SelectMany(p =>
                        _consumerConfiguration.Topics.Select(t => new TopicPartition(t, p))
                    ).ToList());
                }
                else
                {
                    _consumer.Subscribe(_consumerConfiguration.Topics);
                }

                while (!combinedCt.IsCancellationRequested)
                    Consume(combinedCt.Token);

            }
            catch (OperationCanceledException) when (combinedCt.IsCancellationRequested)
            {
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Consumption failed {consumerName}", _consumerName);
                throw;
            }
            finally
            {
                _logger.LogInformation("Stop consumption.. {consumerName}", _consumerName);
                var consumersTasks = _partitionConsumers.Values.Select(it => it.Awaiter).ToArray();

                try
                {
                    StopPartitionConsumers(_partitionConsumers.Keys);
                }
                finally
                {
                    _consumer.Close();
                    Task.WhenAll(consumersTasks).GetAwaiter().GetResult();
                }
            }
        }, TaskCreationOptions.LongRunning);
        
        void Consume(CancellationToken ct)
        {
            var consumeResult = _consumer.Consume(TimeSpan.FromMilliseconds(100));
            
            if (consumeResult is null)
                return;
            
            if (_partitionConsumers.TryGetValue(consumeResult.TopicPartition, out var partition))
            {
                partition.TellAsync(consumeResult, ct).AsTask().GetAwaiter().GetResult();
                return;
            }
            
            throw new Exception("Attempt to consume partition with no assigned partition consumer");
        }
    }

    private void PartitionsRevokedHandler(IConsumer<TKey, TValue> consumer, List<TopicPartitionOffset> partitions)
    {
        _logger.LogInformation("PartitionsRevokedHandler invoking {consumerName}", _consumerName);

        StopPartitionConsumers(partitions.Select(it => it.TopicPartition));

        _logger.LogInformation("PartitionsRevokedHandler invoked {consumerName}", _consumerName);
    }

    private void PartitionsLostHandler(IConsumer<TKey, TValue> consumer, List<TopicPartitionOffset> partitions)
    {
        _logger.LogInformation("PartitionsLostHandler invoking {consumerName}", _consumerName);

        StopPartitionConsumers(partitions.Select(it => it.TopicPartition));

        _logger.LogInformation("PartitionsLostHandler invoked {consumerName}", _consumerName);
    }

    private void PartitionsAssignedHandler(IConsumer<TKey, TValue> consumer, List<TopicPartition> partitions)
    {
        _logger.LogInformation("PartitionsAssignedHandler invoking {consumerName}", _consumerName);

        foreach (var partition in partitions)
        {
            _logger.LogInformation("Creating partition consumers {topic} {partition}", partition.Topic,
                partition.Partition.Value);

            var partitionConsumer =
                _partitionConsumerFactory(partition, new KafkaClientConsumerCommitter<TKey, TValue>(_consumer)).AsTask()
                    .Result;

            partitionConsumer.Awaiter.ContinueWith(_ => _shutdownCancellationTokenSource.Cancel());

            _partitionConsumers.TryAdd(partition, partitionConsumer);

            _logger.LogInformation("Created partition consumers {topic} {partition}", partition.Topic,
                partition.Partition.Value);
        }

        if (_consumerConfiguration.PartitionsDeAssignedHandler is not null)
            _consumerConfiguration.PartitionsAssignedHandler?.HandleAsync(partitions).GetAwaiter().GetResult();;

        _logger.LogInformation("PartitionsAssignedHandler invoked {consumerName}", _consumerName);
    }

    private void StopPartitionConsumers(IEnumerable<TopicPartition> partitions)
    {
        foreach (var partition in partitions)
            StopPartitionConsumer(partition);
            
        if (_consumerConfiguration.PartitionsDeAssignedHandler is not null)
            _consumerConfiguration.PartitionsDeAssignedHandler.HandleAsync(partitions).GetAwaiter().GetResult();;
        
        void StopPartitionConsumer(TopicPartition partition)
        {
            _logger.LogInformation("Stopping partition {topic} {partition}", partition.Topic, partition.Partition.Value);

            if (!_partitionConsumers.Remove(partition, out var partitionConsumer))
                return;
        
            partitionConsumer.StopAsync().AsTask().GetAwaiter().GetResult();

            try
            {
                _logger.LogInformation("Wait partition consumer task done started" +
                                       " {topic} {partition}", partition.Topic, partition.Partition.Value);

                WithExceptionIgnore(() => partitionConsumer.Awaiter)
                    .WaitAsync(TimeSpan.FromMinutes(2), _shutdownCancellationTokenSource.Token).GetAwaiter().GetResult();

                _logger.LogInformation("Wait partition consumer task done finished" +
                                       " {topic} {partition}", partition.Topic, partition.Partition.Value);
            }
            catch
            {
                _logger.LogWarning("Partition consumer did not manage to finish in time" +
                                       " {topic} {partition}", partition.Topic, partition.Partition.Value);
            }

            _logger.LogInformation("Stopping partition done {topic} {partition}", partition.Topic, partition.Partition.Value);
        }
    }

    private static async Task WithExceptionIgnore(Func<Task> action)
    {
        try
        {
            await action();
        }
        catch (Exception)
        {
            // Ignore
        }
    }

    private void StatisticsHandler(IConsumer<TKey, TValue> consumer, string stats)
    {
        var clientStats = JsonSerializer.Deserialize<KafkaClientStats>(stats);
    }
}

internal struct KafkaClientStats
{
    [JsonPropertyName("replyq")] public int MessageQueueCount { get; set; }
}