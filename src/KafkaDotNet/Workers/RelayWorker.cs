using KafkaDotNet.Workers.Abstractions;

namespace KafkaDotNet.Workers;

public abstract class RelayWorker<TIn> : IWorker
{
    public Task Awaiter { get; private set; }
    protected CancellationToken StoppingToken => _stoppingTokenSource.Token;
    private readonly CancellationTokenSource _stoppingTokenSource;
    private readonly IAsyncEnumerable<TIn> _input;

    protected RelayWorker(IAsyncEnumerable<TIn> input)
    {
        _input = input;
        _stoppingTokenSource = new CancellationTokenSource();
    }
    
    private async Task ConsumeAsyncInternal()
    {
        try
        {
            await ConsumeAsync(_input);
        }
        catch (OperationCanceledException e) when (e.CancellationToken == StoppingToken)
        {
        }
        finally
        {
            await StopAsync();
        }
    }

    protected abstract Task ConsumeAsync(IAsyncEnumerable<TIn> input);

    public virtual ValueTask ActivateAsync(IWorkersFactory factory)
    {
        Awaiter = Task.Run(ConsumeAsyncInternal);
        return ValueTask.CompletedTask;
    }

    public virtual ValueTask StopAsync()
    {
        _stoppingTokenSource.Cancel();
        return ValueTask.CompletedTask;
    }
}