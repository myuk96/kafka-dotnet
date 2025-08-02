using System.Buffers;
using System.Threading.Channels;
using KafkaDotNet.Workers;
using KafkaDotNet.Workers.Abstractions;

namespace KafkaDotNet.Consumer.BatchAccumulator.Async;

public class AsyncBatchAccumulator<T> : RelayWorker<T>
{
    private readonly AsyncBatchAccumulatorConfig _config;
    private readonly Func<T[], int, CancellationToken, Task> _onExecution;
    private BatchExecutor<T>? _executor;

    private Task<bool> _waitItemsTask = Task.FromResult(true);
    private readonly ArrayPool<T> _arrayPool;

    public AsyncBatchAccumulator(AsyncBatchAccumulatorConfig config, IAsyncEnumerable<T> items,
        Func<T[], int, CancellationToken, Task> onExecution)
        : base(items)
    {
        _arrayPool = ArrayPool<T>.Create(config.MaxItems, 5);
        _config = config;
        _onExecution = onExecution;
    }

    public override async ValueTask ActivateAsync(IWorkersFactory factory)
    {
        _executor = await factory.CreateAsync(() => new BatchExecutor<T>(_onExecution,
            Channel.CreateBounded<(T[], int, TaskCompletionSource)>(
                new BoundedChannelOptions(2)
                {
                    AllowSynchronousContinuations = false,
                    FullMode = BoundedChannelFullMode.Wait,
                    SingleReader = true,
                    SingleWriter = true
                })));

        _executor.Awaiter.ContinueWith(async _ =>
        {
            await _executor.StopAsync();
            await StopAsync();
        });
        
        await base.ActivateAsync(factory);
    }

    protected override async Task ConsumeAsync(IAsyncEnumerable<T> input)
    {
        try
        {
            var previousBatchProcessingTask = Task.CompletedTask;
            var enumerator = input.GetAsyncEnumerator();
            _waitItemsTask = enumerator.MoveNextAsync().AsTask();

            while (!StoppingToken.IsCancellationRequested && await _waitItemsTask.WaitAsync(StoppingToken))
            {
                var batch = _arrayPool.Rent(_config.MaxItems);
                var lastItemIndex = -1;

                var lingerTask = Task.Delay(_config.Linger, StoppingToken);

                while (lastItemIndex + 1 < _config.MaxItems)
                {
                    StoppingToken.ThrowIfCancellationRequested();

                    if (lingerTask.IsCompleted && previousBatchProcessingTask.IsCompleted)
                    {
                        if (_waitItemsTask.IsCompleted)
                        {
                            if (_waitItemsTask.Result == false)
                                break;

                            batch[++lastItemIndex] = enumerator.Current;
                            _waitItemsTask = enumerator.MoveNextAsync().AsTask();
                            break;
                        }
                    }

                    _ = lingerTask.IsCompleted
                        ? await Task.WhenAny(_waitItemsTask, previousBatchProcessingTask)
                        : await Task.WhenAny(_waitItemsTask, lingerTask);

                    if (lingerTask.IsCompleted && previousBatchProcessingTask.IsCompleted)
                        break;

                    if (_waitItemsTask.IsCompleted)
                    {
                        if (_waitItemsTask.Result == false)
                            break;

                        batch[++lastItemIndex] = enumerator.Current;
                        _waitItemsTask = enumerator.MoveNextAsync().AsTask();
                    }
                }

                if (lastItemIndex < 0)
                {
                    previousBatchProcessingTask = Task.CompletedTask;
                    continue;
                }

                var processingBatchTaskCompletionSource =
                    new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var batch1 = batch;
                processingBatchTaskCompletionSource.Task.ContinueWith(t => _arrayPool.Return(batch1));

                await _executor!.TellAsync((batch, lastItemIndex, processingBatchTaskCompletionSource), StoppingToken);

                previousBatchProcessingTask = processingBatchTaskCompletionSource.Task;
            }
        }
        finally
        {
            await _executor!.StopAsync();
            await _executor.Awaiter;
        }
    }

    public override async ValueTask StopAsync()
    {
        if (_executor != null)
            await _executor.StopAsync();
        
        await base.StopAsync();
    }
}