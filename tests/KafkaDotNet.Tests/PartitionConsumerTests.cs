using Confluent.Kafka;
using FakeItEasy;
using KafkaDotNet.Consumer;
using KafkaDotNet.Consumer.Abstraction;
using KafkaDotNet.Consumer.BatchAccumulator;
using KafkaDotNet.Consumer.BatchAccumulator.Async;
using KafkaDotNet.Consumer.PartitionCommitter.AsyncPartitionCommitter;
using KafkaDotNet.Consumer.PartitionConsumer;
using KafkaDotNet.Workers;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaDotNet.Tests;

public class PartitionConsumerTests
{
    private readonly WorkersFactory _workersFactory = new();
    private readonly IEventCommitter<Ignore, TestClass> _committer = A.Fake<IEventCommitter<Ignore, TestClass>>();
    
    [Fact]
    public async Task Should_HandleSingleMessage()
    {
        var consumer = A.Fake<IConsumer<Ignore, TestClass>>();
        var handler = A.Fake<IEventHandler<Ignore, TestClass>>();
        var consumerResult = new ConsumeResult<Ignore, TestClass>()
        {
            Message = new Message<Ignore, TestClass>()
        };
        
        A.CallTo(() => consumer.Commit(consumerResult));
        A.CallTo(() => handler.HandleAsync(
            A<ConsumeContext<Ignore, TestClass>>._,
            A<CancellationToken>._)).Returns(Task.CompletedTask);

        var partitionConsumer = await _workersFactory.CreateAsync(() =>
            new PartitionConsumer<Ignore, TestClass>(new Partition(1), "test", null, _committer, null!, 10, handler, null!,
                new Logger<PartitionConsumer<Ignore, TestClass>>(new NullLoggerFactory())));

        await partitionConsumer.TellAsync(consumerResult, CancellationToken.None);

        await Task.Delay(TimeSpan.FromSeconds(1));

        await partitionConsumer.StopAsync();
        await partitionConsumer.Awaiter;
        
        A.CallTo(() => handler.HandleAsync(A<ConsumeContext<Ignore, TestClass>>._,
            A<CancellationToken>._)).MustHaveHappenedOnceExactly();
    }
    
    [Fact]
    public async Task Should_HandleBatchMessages()
    {
        var consumer = A.Fake<IConsumer<Ignore, TestClass>>();
        var handler = A.Fake<IBatchEventHandler<Ignore, TestClass>>();
        var consumerResult = new ConsumeResult<Ignore, TestClass>()
        {
            Message = new Message<Ignore, TestClass>()
        };
        
        A.CallTo(() => consumer.Commit(consumerResult));
        A.CallTo(() => handler.HandleAsync(
            A<ConsumeContext<Ignore, TestClass>[]>._,
            A<CancellationToken>._)).Returns(Task.CompletedTask);
        
        var partitionConsumer = await _workersFactory.CreateAsync(() => new PartitionConsumer<Ignore, TestClass>(
            new Partition(1), "test", new AsyncBatchAccumulatorConfig()
            {
                Linger = TimeSpan.FromSeconds(100),
                MaxItems = 2
            }, _committer, null!, 10, null!, handler,
            new Logger<PartitionConsumer<Ignore, TestClass>>(new NullLoggerFactory())));

        await partitionConsumer.TellAsync(consumerResult, CancellationToken.None);
        await partitionConsumer.TellAsync(consumerResult, CancellationToken.None);
        
        await Task.Delay(TimeSpan.FromSeconds(1));

        await partitionConsumer.StopAsync();
        await partitionConsumer.Awaiter;
        
        A.CallTo(() => handler.HandleAsync(A<ConsumeContext<Ignore, TestClass>[]>
                .That.Matches(v => v.Length == 2),
            A<CancellationToken>._)).MustHaveHappenedOnceExactly();
    }
}