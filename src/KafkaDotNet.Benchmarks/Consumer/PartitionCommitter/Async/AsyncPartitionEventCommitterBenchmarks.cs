using BenchmarkDotNet.Attributes;
using Confluent.Kafka;
using KafkaDotNet.Consumer.PartitionCommitter;
using KafkaDotNet.Consumer.PartitionCommitter.Async;
using KafkaDotNet.Workers;
using KafkaDotNet.Workers.Abstractions;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaDotNet.Benchmarks.Consumer.PartitionCommitter.Async;

[MemoryDiagnoser]
public class AsyncPartitionEventCommitterBenchmark
{
    private List<CommittedItem<string, string>> _items;
    private AsyncPartitionEventCommitter<string, string>? _committer;

    [Params(100, 1000)]
    public int ItemCount;

    [Params(5, 50)]
    public int BatchSize;

    [Params(5, 50)] // in milliseconds
    public int LingerMs;

    [GlobalSetup]
    public void Setup()
    {
        _items = new List<CommittedItem<string, string>>();
        for (int i = 0; i < ItemCount; i++)
        {
            _items.Add(new CommittedItem<string, string>(Kind.After,
                new ConsumeResult<string, string>()
                {
                    Offset = new Offset(i),
                    Topic = "benchmark-topic",
                    Partition = new Partition(0)
                }));
        }
    }

    [Benchmark]
    public async Task RunFullCommitCycle()
    {
        var config = new AsyncPartitionCommitterConfig
        {
            MaxItems = BatchSize,
            Linger = TimeSpan.FromMilliseconds(LingerMs),
            OnCommitHandler = null
        };
        var factory = new WorkersFactory();

        var committer = await factory.CreateAsync(() => new AsyncPartitionEventCommitter<string, string>(
            new MockCommitter(),
            new Partition(0),
            config,
            NullLogger<AsyncPartitionEventCommitter<string, string>>.Instance,
            "benchmark-topic"));

        foreach (var item in _items)
        {
            await committer.CommitAsync(item, CancellationToken.None);
        }

        await committer.StopAsync();
    }

    private class MockCommitter : IConsumerCommitter<string, string>
    {
        public void Commit(ConsumeResult<string, string> result) { /* simulate success */ }
    }
}
