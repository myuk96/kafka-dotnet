using System.Threading.Channels;
using KafkaDotNet.Workers.Abstractions;

namespace KafkaDotNet.Workers;

public abstract class WorkerBase<TIn> : IMessageBoxWorker<TIn>
{
    public Task Awaiter { get; private set; }
    protected CancellationToken StoppingToken => _stoppingTokenSource.Token;
    private readonly CancellationTokenSource _stoppingTokenSource;
    private readonly Channel<TIn> _channel;
    
    protected WorkerBase(Channel<TIn> channel)
    {
        _channel = channel;
        _stoppingTokenSource = new CancellationTokenSource();
    }

    private async Task ConsumeAsyncInternal()
    {
        try
        {
            await ConsumeAsync(GetAsyncEnumerable());
        }
        catch (OperationCanceledException) when (StoppingToken.IsCancellationRequested)
        {
        }
        finally
        {
            await StopAsync();
        }


        async IAsyncEnumerable<TIn> GetAsyncEnumerable()
        {
            while (!StoppingToken.IsCancellationRequested)
            {
                TIn? result;
                
                try
                {
                    while (!_channel.Reader.TryRead(out result))
                    {
                        if (!await _channel.Reader.WaitToReadAsync(StoppingToken).ConfigureAwait(false)) 
                            yield break;
                    }
                }
                catch (OperationCanceledException) when (StoppingToken.IsCancellationRequested)
                {
                    yield break;
                }
                catch (ChannelClosedException) when (_channel.Reader.Completion.IsCompleted)
                {
                    yield break;
                }
                
                yield return result;
            }
        }
    }

    protected abstract Task ConsumeAsync(IAsyncEnumerable<TIn> input);

    public virtual ValueTask ActivateAsync(IWorkersFactory factory)
    {
        Awaiter = Task.Run(ConsumeAsyncInternal);
        return ValueTask.CompletedTask;
    }

    public ValueTask TellAsync(TIn value, CancellationToken ct = default)
    {
        return !_channel.Writer.TryWrite(value) ? _channel.Writer.WriteAsync(value, ct) : ValueTask.CompletedTask;
    }

    public virtual ValueTask StopAsync()
    {
        _stoppingTokenSource.Cancel();
        _channel.Writer.TryComplete();
        
        return ValueTask.CompletedTask;
    }
}