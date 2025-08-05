using KafkaDotNet.Workers.Abstractions;

namespace KafkaDotNet.Workers;

public class WorkersFactory : IWorkersFactory
{
    public async ValueTask<T> CreateAsync<T>(Func<T> factory) where T : IWorker
    {
        var result = factory();
        await result.ActivateAsync(this);
        return result;
    }
}