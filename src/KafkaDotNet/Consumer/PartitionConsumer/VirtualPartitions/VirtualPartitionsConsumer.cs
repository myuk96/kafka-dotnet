using System.Threading.Channels;
using Confluent.Kafka;
using KafkaDotNet.Workers;
using KafkaDotNet.Workers.Abstractions;
using Microsoft.Extensions.Logging;

namespace KafkaDotNet.Consumer.PartitionConsumer.VirtualPartitions;

public class VirtualPartitionsConsumer<TKey, TValue> : WorkerBase<ConsumeResult<TKey, TValue>> where TValue : class
{
    private readonly Partition _partition;
    private readonly string _topicName;
    private readonly VirtualPartitionsConsumerConfig<TKey, TValue> _config;
    private readonly Func<int, int, ValueTask<IMessageBoxWorker<ConsumeResult<TKey, TValue>>>> _partitionConsumerFactory;
    private readonly ILogger<VirtualPartitionsConsumer<TKey, TValue>> _logger;
    private readonly Dictionary<int, IMessageBoxWorker<ConsumeResult<TKey, TValue>>> _consumers = new();

    public VirtualPartitionsConsumer(
        Partition partition,
        string topicName,
        VirtualPartitionsConsumerConfig<TKey, TValue> config,
        Func<int, int, ValueTask<IMessageBoxWorker<ConsumeResult<TKey, TValue>>>> partitionConsumerFactory,
        ILogger<VirtualPartitionsConsumer<TKey, TValue>> logger)
        : base(Channel.CreateBounded<ConsumeResult<TKey, TValue>>(
            new BoundedChannelOptions(1)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = true,
                AllowSynchronousContinuations = true,
            }))
    {
        _partition = partition;
        _topicName = topicName;
        _config = config;
        _partitionConsumerFactory = partitionConsumerFactory;
        _logger = logger;
    }

    public override async ValueTask ActivateAsync(IWorkersFactory factory)
    {
        await base.ActivateAsync(factory);
    }

    protected override async Task ConsumeAsync(IAsyncEnumerable<ConsumeResult<TKey, TValue>> input)
    {
        var prefetchCount = _config.PrefetchCount % _config.VirtualPartitions;
        
        if (prefetchCount == 0)
            throw new ArgumentException("Prefetch count is invalid");

        try
        {
            await foreach (var consumeResult in input.WithCancellation(StoppingToken))
            {
                var partition = _config.Partitioner(consumeResult);
            
                if (!_consumers.TryGetValue(partition, out var consumer))
                {
                    consumer = await _partitionConsumerFactory(partition, prefetchCount);
                    consumer.Awaiter.ContinueWith(it => StopAsync());
                
                    _consumers.Add(partition, consumer);
                }

                await consumer.TellAsync(consumeResult, StoppingToken);
            }
        }
        finally
        {
            foreach (var messageBoxWorker in _consumers.Values) 
                await messageBoxWorker.StopAsync();

            await Task.WhenAll(_consumers.Values.Select(it => it.Awaiter));
        }
    }
    
    public override async ValueTask StopAsync()
    {
        foreach (var messageBoxWorker in _consumers.Values) 
            await messageBoxWorker.StopAsync();
        
        await base.StopAsync();
    }
}