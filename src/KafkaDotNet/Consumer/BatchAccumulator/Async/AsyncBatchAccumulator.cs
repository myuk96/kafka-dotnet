using System.Buffers;
using System.Threading.Channels;
using KafkaDotNet.Helpers;
using KafkaDotNet.Workers;
using KafkaDotNet.Workers.Abstractions;
using Microsoft.Extensions.ObjectPool;

namespace KafkaDotNet.Consumer.BatchAccumulator.Async;

public class AsyncBatchAccumulator<T> : RelayWorker<T>
{
    private readonly AsyncBatchAccumulatorConfig _config;
    private readonly Func<T[], int, CancellationToken, Task> _onExecution;
    private readonly ObjectPool<Signal> _signalPool = new DefaultObjectPool<Signal>(
        new DefaultPooledObjectPolicy<Signal>(), maximumRetained: 100);
    private BatchExecutor<T>? _executor;

    private ValueTask<bool> _waitItemsTask = ValueTask.FromResult(true);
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
            Channel.CreateBounded<(T[], int, Signal)>(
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
        }, TaskContinuationOptions.RunContinuationsAsynchronously);
        
        await base.ActivateAsync(factory);
    }

    protected override async Task ConsumeAsync(IAsyncEnumerable<T> input)
    {
        try
        {
            using var linger = new LingerSignal(_config.Linger);
            
            var previousBatchProcessingTask = Task.CompletedTask;
            
            var enumerator = input.GetAsyncEnumerator(StoppingToken);
            _waitItemsTask = enumerator.MoveNextAsync();

            while (!StoppingToken.IsCancellationRequested && await _waitItemsTask)
            {
                var batch = _arrayPool.Rent(_config.MaxItems);
                var lastItemIndex = -1;
                
                var lingerTask = linger.ResetAndGiveAnotherWaitingTask();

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
                            _waitItemsTask = enumerator.MoveNextAsync();
                            break;
                        }
                    }
                    
                    if (lingerTask.IsCompleted && previousBatchProcessingTask.IsCompleted)
                        break;

                    if (_waitItemsTask.IsCompleted)
                    {
                        if (_waitItemsTask.Result == false)
                            break;

                        batch[++lastItemIndex] = enumerator.Current;
                        _waitItemsTask = enumerator.MoveNextAsync();
                    }
                    else
                    {
                        await Task.Yield();
                    }
                }

                if (lastItemIndex < 0)
                {
                    previousBatchProcessingTask = Task.CompletedTask;
                    continue;
                }
                
                var signal = _signalPool.Get();
                previousBatchProcessingTask = HandleBatchCleanupAsync(signal, batch);
                
                var tell = _executor!.TellAsync((batch, lastItemIndex, signal), StoppingToken);
                if (!tell.IsCompleted)
                    await tell;
            }
        }
        finally
        {
            await _executor!.StopAsync();
            await _executor.Awaiter;
        }

        return;

        // ReSharper disable once AsyncVoidMethod
        async Task HandleBatchCleanupAsync(Signal signal, T[] batch)
        {
            try
            {
                await signal.WaitAsync();
            }
            finally
            {
                signal.Reset();
                _signalPool.Return(signal);
                _arrayPool.Return(batch);
            }
        }
    }

    public override async ValueTask StopAsync()
    {
        if (_executor != null)
            await _executor.StopAsync();
        
        await base.StopAsync();
    }
}