using System.Threading.Channels;
using Confluent.Kafka;
using KafkaDotNet.Consumer.Abstraction;
using KafkaDotNet.Consumer.BatchAccumulator.Async;
using KafkaDotNet.Consumer.PartitionCommitter;
using KafkaDotNet.Workers;
using KafkaDotNet.Workers.Abstractions;
using Microsoft.Extensions.Logging;

namespace KafkaDotNet.Consumer.PartitionConsumer;

public class PartitionConsumer<TKey, TValue> : WorkerBase<ConsumeResult<TKey, TValue>> where TValue : class
{
    private readonly Partition _partition;
    private readonly string _topicName;
    private readonly AsyncBatchAccumulatorConfig? _batchConfiguration;
    private readonly IHeadersDeserializer _headersDeserializer;
    private readonly IEventHandler<TKey, TValue> _handler;
    private readonly IBatchEventHandler<TKey, TValue> _batchEventHandler;
    private readonly ILogger<PartitionConsumer<TKey, TValue>> _logger;
    
    private readonly IEventCommitter<TKey, TValue> _committer;
    private AsyncBatchAccumulator<ConsumeResult<TKey, TValue>>? _batchAccumulator;
    private IWorkersFactory? _factory;

    public PartitionConsumer(Partition partition, string topicName,
        AsyncBatchAccumulatorConfig? batchConfiguration,
        IEventCommitter<TKey, TValue> committer, IHeadersDeserializer headersDeserializer,
        int prefetchCountPerPartition, IEventHandler<TKey, TValue> handler,
        IBatchEventHandler<TKey, TValue> batchEventHandler, ILogger<PartitionConsumer<TKey, TValue>> logger)
        : base(Channel.CreateBounded<ConsumeResult<TKey, TValue>>(
            new BoundedChannelOptions(prefetchCountPerPartition)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = true,
                AllowSynchronousContinuations = false,
            }))
    {
        _partition = partition;
        _topicName = topicName;
        _batchConfiguration = batchConfiguration;
        _headersDeserializer = headersDeserializer;
        _handler = handler;
        _batchEventHandler = batchEventHandler;
        _logger = logger;
        _committer = committer;
    }

    public override async ValueTask ActivateAsync(IWorkersFactory factory)
    {
        _factory = factory;
        await base.ActivateAsync(factory);
    }

    protected override async Task ConsumeAsync(IAsyncEnumerable<ConsumeResult<TKey, TValue>> input)
    {
        _logger.LogInformation("Start consuming partition {partition} {topic}",
            _partition.Value, _topicName);
        
        ArgumentNullException.ThrowIfNull(_committer);
        
        try
        {
            var consumeTask = (_batchConfiguration is not null
                ? BatchConsumeInternal(input)
                : SingleConsumeInternal(input, StoppingToken));

            var commiterTask = _committer is IWorker committer
                ? committer.Awaiter : Task.CompletedTask;
            
            await foreach (var task in Task.WhenEach([commiterTask, consumeTask]))
            {
                if (task.IsFaulted)
                    await task;
            }
        }
        catch (OperationCanceledException) when (StoppingToken.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            _logger.LogError(e, "Partition consumption failed {partition} {topic}",
                _partition.Value, _topicName);
            throw;
        }
    }

    private async Task BatchConsumeInternal(IAsyncEnumerable<ConsumeResult<TKey, TValue>> values)
    {
        if (_batchConfiguration is null)
            throw new InvalidOperationException("Batch consume not configured");
        
        _batchAccumulator = await _factory!.CreateAsync(() => new AsyncBatchAccumulator<ConsumeResult<TKey, TValue>>(_batchConfiguration,
            values, (results, i, ct) =>
            {
                var batch = results.Take(i + 1).Select(it =>
                    new ConsumeContext<TKey, TValue>()
                    {
                        Key = it.Message.Key,
                        Value = it.Message.Value,
                    }).ToArray();
                
                return _batchEventHandler.HandleAsync(batch, ct)
                    .ContinueWith(_ => _committer.CommitAsync(new(Kind.After, results[i]), ct), ct);
            }));

        await _batchAccumulator.Awaiter;
    }
    
    private async Task SingleConsumeInternal(IAsyncEnumerable<ConsumeResult<TKey, TValue>> values, CancellationToken ct)
    {
        await foreach (var consumeResult in values.WithCancellation(ct))
        {
            await _handler.HandleAsync(new ConsumeContext<TKey, TValue>()
            {
                Key = consumeResult.Message.Key,
                Value = consumeResult.Message.Value,
            }, ct);
            
            await _committer.CommitAsync(new(Kind.After, consumeResult), ct).ConfigureAwait(false);
        }
    }

    public override async ValueTask StopAsync()
    {
        if (_committer is IWorker committer)
            await committer.StopAsync();
        
        if (_batchAccumulator is not null)
            await _batchAccumulator.StopAsync();
        
        await base.StopAsync();
    }
}