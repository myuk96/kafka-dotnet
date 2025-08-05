namespace KafkaDotNet.Workers.Abstractions;

public interface IWorker
{
    Task Awaiter { get; }
    ValueTask ActivateAsync(IWorkersFactory factory);
    ValueTask StopAsync();
}