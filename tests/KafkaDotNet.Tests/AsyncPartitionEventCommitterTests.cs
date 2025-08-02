using Confluent.Kafka;
using FakeItEasy;
using KafkaDotNet.Consumer.PartitionCommitter;
using KafkaDotNet.Consumer.PartitionCommitter.AsyncPartitionCommitter;
using KafkaDotNet.Workers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaDotNet.Tests;

public class AsyncPartitionEventCommitterTests
{
    private readonly WorkersFactory _workersFactory = new();
    
    [Fact]
    public async Task Should_Commit_LimitReached()
    {
        var consumer = A.Fake<IConsumerCommitter<Ignore, TestClass>>();
        var consumerResult = new ConsumeResult<Ignore, TestClass>();

        A.CallTo(() => consumer.Commit(consumerResult));

        var committer = await _workersFactory.CreateAsync(() => new AsyncPartitionEventCommitter<Ignore, TestClass>(consumer,
            new Partition(1), new()
            {
                Linger = TimeSpan.FromHours(1),
                MaxItems = 1,
            }, new Logger<AsyncPartitionEventCommitter<Ignore, TestClass>>(new NullLoggerFactory()), "test"));

        await committer.TellAsync(new(Kind.Before, consumerResult), CancellationToken.None);

        await Task.Delay(TimeSpan.FromSeconds(1));
        
        A.CallTo(() => consumer.Commit(consumerResult)).MustHaveHappened();
    }
    
    [Fact]
    public async Task Should_Commit_LingerReached()
    {
        var consumer = A.Fake<IConsumerCommitter<Ignore, TestClass>>();
        var consumerResult = new ConsumeResult<Ignore, TestClass>();

        A.CallTo(() => consumer.Commit(consumerResult));
        
        var committer = await _workersFactory.CreateAsync(() => new AsyncPartitionEventCommitter<Ignore, TestClass>(consumer, new Partition(1), new()
        {
            Linger = TimeSpan.FromMilliseconds(10),
            MaxItems = 100,
        }, new Logger<AsyncPartitionEventCommitter<Ignore, TestClass>>(new NullLoggerFactory()), "test"));

        await committer.TellAsync(new(Kind.Before, consumerResult), CancellationToken.None);

        await Task.Delay(TimeSpan.FromSeconds(5));

        A.CallTo(() => consumer.Commit(consumerResult)).MustHaveHappened(1, Times.Exactly);
    }
    
    [Fact]
    public async Task Should_NotCommit()
    {
        var consumer = A.Fake<IConsumerCommitter<Ignore, TestClass>>();
        var consumerResult = new ConsumeResult<Ignore, TestClass>();

        A.CallTo(() => consumer.Commit(consumerResult));

        var committer = await _workersFactory.CreateAsync(() => new AsyncPartitionEventCommitter<Ignore, TestClass>(consumer,
            new Partition(1), new()
            {
                Linger = TimeSpan.FromSeconds(10),
                MaxItems = 100,
            }, new Logger<AsyncPartitionEventCommitter<Ignore, TestClass>>(new NullLoggerFactory()), "test"));

        await committer.TellAsync(new(Kind.Before, consumerResult), CancellationToken.None);
        
        await Task.Delay(TimeSpan.FromSeconds(5));

        A.CallTo(() => consumer.Commit(consumerResult)).MustNotHaveHappened();
    }
}