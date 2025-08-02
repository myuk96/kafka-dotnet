using System.Threading.Channels;
using KafkaDotNet.Workers;

namespace KafkaDotNet.Consumer.BatchAccumulator.Async;

public class BatchExecutor<T> : WorkerBase<(T[], int, TaskCompletionSource ProcessingBatchTask)>
{
    private readonly Func<T[], int, CancellationToken, Task> _onExecution;
    
    public BatchExecutor(Func<T[], int, CancellationToken, Task> onExecution, 
        Channel<(T[], int, TaskCompletionSource ProcessingBatchTask)> channel) : base(channel)
    {
        _onExecution = onExecution ?? throw new ArgumentNullException(nameof(onExecution));
    }

    protected override async Task ConsumeAsync(IAsyncEnumerable<(T[], int, TaskCompletionSource ProcessingBatchTask)> input)
    {
        await foreach (var item in input.WithCancellation(StoppingToken))
        {
            try
            {
                await _onExecution(item.Item1, item.Item2, StoppingToken);
            }
            finally
            {
                item.ProcessingBatchTask.SetResult();
            }
        }
    }
}