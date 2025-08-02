using System.Threading.Channels;
using Confluent.Kafka;
using KafkaDotNet.Consumer.Abstraction;
using KafkaDotNet.Workers;
using Microsoft.Extensions.Logging;

namespace KafkaDotNet.Consumer.PartitionCommitter.AsyncPartitionCommitter;

public class AsyncPartitionEventCommitter<TKey, TValue> : WorkerBase<CommittedItem<TKey, TValue>>, 
    IEventCommitter<TKey, TValue>
{
    private readonly IConsumerCommitter<TKey, TValue> _committer;
    private readonly ILogger<AsyncPartitionEventCommitter<TKey, TValue>> _logger;
    private readonly string _topicName;
    private readonly Partition _partition;
    private readonly AsyncPartitionCommitterConfig _configuration;
    private Task<bool> _waitItemsTask = Task.FromResult(true);

    public AsyncPartitionEventCommitter(IConsumerCommitter<TKey, TValue> committer, Partition partition,
        AsyncPartitionCommitterConfig configuration, ILogger<AsyncPartitionEventCommitter<TKey, TValue>> logger,
        string topicName) : base(Channel.CreateBounded<CommittedItem<TKey, TValue>>(
        new BoundedChannelOptions(1)
        {
            AllowSynchronousContinuations = false,
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true
        }))
    {
        _committer = committer;
        _logger = logger;
        _topicName = topicName;
        _partition = partition;
        _configuration = configuration;
    }
    
    
    public ValueTask CommitAsync(CommittedItem<TKey, TValue> item, CancellationToken ct)
        => TellAsync(item, ct);
    
    protected override async Task ConsumeAsync(IAsyncEnumerable<CommittedItem<TKey, TValue>> input)
    {
        ConsumeResult<TKey, TValue>? lastItem = null;
        
        var enumerator = input.GetAsyncEnumerator();
        _waitItemsTask = enumerator.MoveNextAsync().AsTask();

        while (await _waitItemsTask && !StoppingToken.IsCancellationRequested)
        {
            try
            {
                var lingerTask = Task.Delay(_configuration.Linger, StoppingToken);
                var i = 0;

                while (i < _configuration.MaxItems && !lingerTask.IsCompleted)
                {
                    var completedTask = await Task.WhenAny(_waitItemsTask, lingerTask);
                                   
                    if (completedTask == _waitItemsTask)
                    {
                        if (_waitItemsTask.Result == false)
                            break;

                        i++;
                        lastItem = enumerator.Current.Item;

                        _waitItemsTask = enumerator.MoveNextAsync().AsTask();
                        continue;
                    }
                    
                    if (completedTask == lingerTask)
                    {
                        _logger.LogTrace(
                            "Linger timeout reached, committing messages {partitionId} {topic}", _partition.Value,
                            _topicName);
                        break;
                    }
                }
            }
            catch (OperationCanceledException) when (StoppingToken.IsCancellationRequested)
            {
                _logger.LogWarning("Commit process canceled {partitionId} {topic}", _partition.Value, _topicName);
            }

            // Commit if at least one message was processed
            if (lastItem is not null)
            {
                try
                {
                    _logger.LogTrace("Before commit {partitionId} {topic}", _partition.Value, _topicName);

                    if (_configuration.OnCommitHandler is not null)
                        await _configuration.OnCommitHandler.HandleAsync(StoppingToken);

                    if (!StoppingToken.IsCancellationRequested)
                        Checkpoint(lastItem);
                }
                catch (OperationCanceledException) when (StoppingToken.IsCancellationRequested)
                {
                    _logger.LogWarning("Commit canceled due to token cancellation {partitionId} {topic}",
                        _partition.Value,
                        _topicName);
                }
            }
        }
    }
    
    private void Checkpoint(ConsumeResult<TKey, TValue> result)
    {
        _logger.LogDebug("Partition: {partitionId} {topic} updating checkpoint with offset: {offset}", _partition.Value, _topicName, result.Offset.Value);
        
        try
        {
            _committer.Commit(result);
        }
        catch (KafkaException exception)
        {
            _logger.LogError(exception, "Partition: {partitionId} {topic} checkpoint failed with offset: {offset}", result.TopicPartition.Partition.Value, _topicName, result.Offset.Value);
            throw;
        }
    }
}