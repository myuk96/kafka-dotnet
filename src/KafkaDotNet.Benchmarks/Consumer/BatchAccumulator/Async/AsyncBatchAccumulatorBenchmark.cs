using BenchmarkDotNet.Attributes;
using KafkaDotNet.Consumer.BatchAccumulator.Async;
using KafkaDotNet.Workers;

namespace KafkaDotNet.Benchmarks.Consumer.BatchAccumulator.Async;

[MemoryDiagnoser]
public class AsyncBatchAccumulatorBenchmark
{
    private List<int> _items;

    [Params(1000, 10_000, 100_000, 1_000_000)]
    public int ItemCount;

    [Params(10, 100, 1_000)]
    public int BatchSize;

    [GlobalSetup]
    public void Setup()
    {
        _items = Enumerable.Range(0, ItemCount).ToList();
    }

    [Benchmark]
    public async Task RunFullBatching()
    {
        var config = new AsyncBatchAccumulatorConfig
        {
            MaxItems = BatchSize,
            Linger = TimeSpan.FromMilliseconds(10)
        };

        var factory = new WorkersFactory();

        var accumulator = await factory.CreateAsync(() => new AsyncBatchAccumulator<int>(
            config,
            GenerateAsync(_items),
            async (batch, count, token) =>
            {
                await Task.Yield();
            }));
        
        await accumulator.Awaiter;
        await accumulator.StopAsync();
    }

    private async IAsyncEnumerable<int> GenerateAsync(IEnumerable<int> source)
    {
        foreach (var item in source)
        {
            yield return item;
            await Task.Yield(); // Simulate async streaming
        }
    }
}