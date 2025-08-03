using System.Threading.Channels;
using KafkaDotNet.Consumer.BatchAccumulator;
using KafkaDotNet.Consumer.BatchAccumulator.Async;
using KafkaDotNet.Workers;

namespace KafkaDotNet.Tests;

public class AsyncBatchAccumulatorTests
{
    private readonly WorkersFactory _workersFactory = new();
    
    [Fact]
    public async Task Should_Accumulate_WhenLimitReached()
    {
        var channel = Channel.CreateUnbounded<TestClass>(new UnboundedChannelOptions { SingleReader = true });
        var calls = new List<int>();
        const int batchSize = 100;
        var accumulator = await _workersFactory.CreateAsync(() => new AsyncBatchAccumulator<TestClass>(new()
        {
            MaxItems = batchSize,
            Linger = TimeSpan.FromSeconds(100),
        }, channel.Reader.ReadAllAsync(), (items, i, arg3) =>
        {
            calls.Add(i);
            return Task.CompletedTask;
        }));
        
        foreach (var i in Enumerable.Range(0, batchSize * 2)) 
            channel.Writer.TryWrite(new TestClass());
        
        await Task.Delay(TimeSpan.FromSeconds(1));
        await accumulator.StopAsync();
        
        Assert.Equal(2, calls.Count);
    }
    
    [Fact]
    public async Task Should_AccumulateBatch_WhenLinger()
    {
        var channel = Channel.CreateUnbounded<TestClass>(new UnboundedChannelOptions { SingleReader = true });
        var calls = new List<int>();
        const int batchSize = 100;
        const int expectedBatchSize = batchSize / 2;
        var linger = TimeSpan.FromSeconds(3);
        
        var accumulator = await _workersFactory.CreateAsync(() => new AsyncBatchAccumulator<TestClass>(new()
        {
            MaxItems = batchSize,
            Linger = linger,
        }, channel.Reader.ReadAllAsync(), (items, i, arg3) =>
        {
            calls.Add(items.Count(it => it is not null));
            return Task.CompletedTask;
        }));
        
        foreach (var i in Enumerable.Range(0, expectedBatchSize)) 
            channel.Writer.TryWrite(new TestClass());

        await Task.Delay(linger + TimeSpan.FromSeconds(1));
        
        foreach (var _ in Enumerable.Range(0, expectedBatchSize)) 
            channel.Writer.TryWrite(new TestClass());
        
        await Task.Delay(linger + TimeSpan.FromSeconds(2));
       
        await accumulator.StopAsync();
        
        Assert.Equal(2, calls.Count);
        Assert.Equal(expectedBatchSize, calls[0]);
        Assert.Equal(expectedBatchSize, calls[1]);
    }
    
    [Fact]
    public async Task Should_AccumulateBatch_WhenExecuting_EvenIfLingerReached()
    {
        var channel = Channel.CreateUnbounded<TestClass>(new UnboundedChannelOptions { SingleReader = true });
        var calls = new List<int>();
        const int batchSize = 100;
        const int expectedBatchSize = batchSize / 2;
        var linger = TimeSpan.FromSeconds(3);
        
        var accumulator = await _workersFactory.CreateAsync(() => new AsyncBatchAccumulator<TestClass>(new()
        {
            MaxItems = batchSize,
            Linger = linger,
        }, channel.Reader.ReadAllAsync(), (items, i, arg3) =>
        {
            calls.Add(i+1);
            // Imitate delay
            return calls.Count == 1 ? Task.Delay(linger * 3, arg3) : Task.CompletedTask;
        }));
        
        foreach (var _ in Enumerable.Range(0, batchSize)) 
            channel.Writer.TryWrite(new TestClass());
        
        await Task.Delay(TimeSpan.FromSeconds(1));
        
        channel.Writer.TryWrite(new TestClass());
        
        await Task.Delay(linger * 2);
        
        foreach (var i in Enumerable.Range(0, expectedBatchSize)) 
            channel.Writer.TryWrite(new TestClass());
        
        await Task.Delay(linger + TimeSpan.FromSeconds(2));
        
        await accumulator.StopAsync();
        
        Assert.Equal(2, calls.Count);
        Assert.Equal(batchSize, calls[0]);
        Assert.Equal(expectedBatchSize + 1, calls[1]);
    }
    
    [Fact]
    public async Task Should_ThrowException_WhenExecuteFuncThrowsException()
    {
        var channel = Channel.CreateUnbounded<TestClass>(new UnboundedChannelOptions { SingleReader = true });
        
        var accumulator = await _workersFactory.CreateAsync(() => new AsyncBatchAccumulator<TestClass>(new()
        {
            MaxItems = 1,
            Linger = TimeSpan.FromHours(1),
        }, channel.Reader.ReadAllAsync(), (items, i, arg3) =>
        {
            throw new Exception();
        }));
        
        channel.Writer.TryWrite(new TestClass());
        
        await Assert.ThrowsAsync<Exception>(() => accumulator.Awaiter);
    }
    
    [Fact]
    public async Task Should_Stop_WhenStopCalled()
    {
        var channel = Channel.CreateUnbounded<TestClass>(new UnboundedChannelOptions { SingleReader = true });

        var accumulator = await _workersFactory.CreateAsync(() =>
            new AsyncBatchAccumulator<TestClass>(new()
                {
                    MaxItems = 1,
                    Linger = TimeSpan.FromHours(1),
                }, channel.Reader.ReadAllAsync(),
                (items, i, arg3) => throw new Exception()));

        await Task.Delay(TimeSpan.FromSeconds(10));
        await accumulator.StopAsync();
        await accumulator.Awaiter;
    }
}