using System.Threading.Tasks.Sources;

namespace KafkaDotNet.Helpers;

public sealed class Signal : IValueTaskSource
{
    private ManualResetValueTaskSourceCore<bool> _core = new()
    {
        RunContinuationsAsynchronously = true
    };
    
    private bool _used;

    public ValueTask WaitAsync()
    {
        if (_used) throw new InvalidOperationException("Signal already used");
        _used = true;
        return new ValueTask(this, _core.Version);
    }

    public void SetCompleted()
    {
        _core.SetResult(true);
    }

    public void Reset()
    {
        _used = false;
        _core.Reset();
    }

    // Implementation of IValueTaskSource
    public void GetResult(short token) => _core.GetResult(token);
    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);
    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        => _core.OnCompleted(continuation, state, token, flags);
}