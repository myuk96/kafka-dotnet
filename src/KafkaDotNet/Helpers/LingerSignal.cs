using System.Threading.Tasks.Sources;

namespace KafkaDotNet.Helpers;

public sealed class LingerSignal : IValueTaskSource<bool>, IDisposable
{
    private readonly TimeSpan _duration;
    private ManualResetValueTaskSourceCore<bool> _core;
    private readonly Timer? _timer;
    private short _version;

    public LingerSignal(TimeSpan duration)
    {
        _duration = duration;
        _core = new ManualResetValueTaskSourceCore<bool> { RunContinuationsAsynchronously = true };
        _version = _core.Version;

        _timer = new Timer(_ =>
        {
            Complete();
        }, null,  Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }
    
    private void Complete()
    {
        _core.SetResult(true);
    }

    public ValueTask<bool> ResetAndGiveAnotherWaitingTask()
    {
        _core.Reset();
        _version = _core.Version;
        var task = new ValueTask<bool>(this, _version);
        _timer?.Change(_duration, Timeout.InfiniteTimeSpan);
        
        return task;
    }

    public void Dispose()
    {
        _timer?.Dispose();
    }

    // IValueTaskSource implementation
    public bool GetResult(short token) => _core.GetResult(token);
    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);
    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        => _core.OnCompleted(continuation, state, token, flags);
}
