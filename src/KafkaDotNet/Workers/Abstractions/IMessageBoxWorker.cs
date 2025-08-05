namespace KafkaDotNet.Workers.Abstractions;

public interface IMessageBoxWorker<TValue> : IWorker
{
    ValueTask TellAsync(TValue value, CancellationToken ct);
}