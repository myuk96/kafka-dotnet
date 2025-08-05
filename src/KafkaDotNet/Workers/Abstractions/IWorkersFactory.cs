namespace KafkaDotNet.Workers.Abstractions;

public interface IWorkersFactory
{
    ValueTask<T> CreateAsync<T>(Func<T> factory) where T : IWorker;
}