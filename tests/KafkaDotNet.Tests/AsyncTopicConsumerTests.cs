using Confluent.Kafka;
using FakeItEasy;
using KafkaDotNet.Consumer.PartitionConsumer;
using KafkaDotNet.Consumer.TopicConsumer;
using KafkaDotNet.Consumer.TopicConsumer.ConsumerBuilder;
using KafkaDotNet.Workers.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace KafkaDotNet.Tests;

public class AsyncTopicConsumerTests
{
    private readonly IConsumer<Ignore, TestClass> _consumer = A.Fake<IConsumer<Ignore, TestClass>>();
    private readonly IMessageBoxWorker<ConsumeResult<Ignore, TestClass>> _partitionConsumer = A.Fake<IMessageBoxWorker<ConsumeResult<Ignore, TestClass>>>();
    
    [Fact]
    public async Task Should_ConsumeMessageInAppropriatePartitionConsumer()
    {
        var consumerBuilder = new TestConsumerBuilder(_consumer);
        var partitionConsumerTellTask = new TaskCompletionSource<ConsumeResult<Ignore, TestClass>>();
        var expectedMessage = new ConsumeResult<Ignore, TestClass>()
        {
            Partition = 0,
            Topic = "Test",
            Message = new Message<Ignore, TestClass>()
            {
                Value = new TestClass()
            }
        };
        
        A.CallTo(() => _partitionConsumer.TellAsync(A<ConsumeResult<Ignore, TestClass>>._, A<CancellationToken>._))
            .Invokes((ConsumeResult<Ignore, TestClass> b, CancellationToken c) =>
            {
                partitionConsumerTellTask.TrySetResult(b);
            })
            .Returns(new ValueTask(Task.Run(Task.Yield)));
        
        A.CallTo(() => _partitionConsumer.Awaiter).Returns(Task.CompletedTask);
        
        A.CallTo(() => _partitionConsumer.StopAsync())
            .Returns(ValueTask.CompletedTask);
        
        var sp = new ServiceCollection();
        sp.AddSingleton<ILogger<PartitionConsumer<Ignore, TestClass>>>(
            new Logger<PartitionConsumer<Ignore, TestClass>>(new NullLoggerFactory()));

        A.CallTo(() => _consumer.Subscribe(
            A<string>._
        ));
        
        A.CallTo(() => _consumer.Consume(
            A<TimeSpan>._
        ))
            .Invokes((TimeSpan _) =>
        {
            consumerBuilder.PartitionAssignmentHandler(_consumer, [new TopicPartition("Test", 0)]);
        })
            .Returns(expectedMessage);
        
        var topicConsumer = new AsyncTopicConsumer<Ignore, TestClass>("consumerName",
            new TopicConsumerConfiguration<Ignore, TestClass>()
            {
                PartitionsAssignedHandler = null,
                PartitionsDeAssignedHandler = null,
                Topics = ["Test"],
                KafkaConsumerConfig = new ConsumerConfig(),
                KeyDeserializer = null,
                ValueDeserializer = null,
                PrefetchCountPerPartition = 10,
                HeadersDeserializer = null,
                Partitions = null,
            },
            consumerBuilder,
            (_, _) => ValueTask.FromResult(_partitionConsumer),
            new Logger<AsyncTopicConsumer<Ignore, TestClass>>(new NullLoggerFactory()));

        var ct = new CancellationTokenSource();
        var consumerTask = topicConsumer.StartConsumingAsync(ct.Token);

        var partitionConsumerInput = await partitionConsumerTellTask.Task;
        await ct.CancelAsync();
        await consumerTask;
        
        Assert.Equal(expectedMessage, partitionConsumerInput);
        A.CallTo(() => _partitionConsumer.StopAsync()).MustHaveHappenedOnceExactly();
    }
    
    [Fact]
    public async Task Should_PropagatePartitionConsumerException()
    {
        var consumerBuilder = new TestConsumerBuilder(_consumer);
        var partitionConsumerTellTask = new TaskCompletionSource<ConsumeResult<Ignore, TestClass>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var partitionConsumerStatusTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        
        var expectedMessage = new ConsumeResult<Ignore, TestClass>()
        {
            Partition = 0,
            Topic = "Test",
            Message = new Message<Ignore, TestClass>()
            {
                Value = new TestClass()
            }
        };

        A.CallTo(() => _partitionConsumer.TellAsync(A<ConsumeResult<Ignore, TestClass>>._, A<CancellationToken>._))
            .Invokes((ConsumeResult<Ignore, TestClass> b, CancellationToken c) =>
            {
                partitionConsumerTellTask.TrySetResult(b);
            })
            .Returns(new ValueTask(Task.Run(Task.Yield)));
        
        A.CallTo(() => _partitionConsumer.Awaiter).Returns(partitionConsumerStatusTask.Task);
        
        A.CallTo(() => _partitionConsumer.StopAsync())
            .Returns(ValueTask.CompletedTask);
        
        A.CallTo(() => _consumer.Subscribe(
            A<string>._
        ));
        
        var calls = 0;
        A.CallTo(() => _consumer.Consume(
            A<TimeSpan>._
        ))
            .Invokes((TimeSpan _) =>
        {
            if (calls == 0)
            {
                consumerBuilder.PartitionAssignmentHandler(_consumer, [new TopicPartition("Test", 0)]);
                calls++;
            }
        })
            .Returns(expectedMessage);
        
        var topicConsumer = new AsyncTopicConsumer<Ignore, TestClass>("consumerName",
            new TopicConsumerConfiguration<Ignore, TestClass>()
            {
                PartitionsAssignedHandler = null,
                PartitionsDeAssignedHandler = null,
                Topics = ["Test"],
                KafkaConsumerConfig = new ConsumerConfig(),
                KeyDeserializer = null,
                ValueDeserializer = null,
                PrefetchCountPerPartition = 10,
                HeadersDeserializer = null,
                Partitions = null,
            }, 
            consumerBuilder, 
            (_, _) => ValueTask.FromResult(_partitionConsumer),
            new Logger<AsyncTopicConsumer<Ignore, TestClass>>(new NullLoggerFactory()));
        
        var consumerTask = topicConsumer.StartConsumingAsync(CancellationToken.None);

        await partitionConsumerTellTask.Task;
        partitionConsumerStatusTask.SetException(new Exception());
        
        await Assert.ThrowsAsync<Exception>(() => consumerTask);
    }
    
    [Fact]
    public async Task Should_StopAllPartitionConsumers_WhenExceptionIsThrown()
    {
        var consumerBuilder = new TestConsumerBuilder(_consumer);
        var partitionConsumerTellTask = new TaskCompletionSource<ConsumeResult<Ignore, TestClass>>();
        
        A.CallTo(() => _partitionConsumer.TellAsync(A<ConsumeResult<Ignore, TestClass>>._, A<CancellationToken>._))
            .Invokes((ConsumeResult<Ignore, TestClass> b, CancellationToken c) =>
            {
                partitionConsumerTellTask.TrySetResult(b);
                throw new Exception();
            })
            .Returns(new ValueTask(Task.Run(Task.Yield)));
        A.CallTo(() => _partitionConsumer.Awaiter).Returns(Task.CompletedTask);
        A.CallTo(() => _partitionConsumer.StopAsync())
            .Returns(ValueTask.CompletedTask);
        
        var sp = new ServiceCollection();
        sp.AddSingleton<ILogger<PartitionConsumer<Ignore, TestClass>>>(
            new Logger<PartitionConsumer<Ignore, TestClass>>(new NullLoggerFactory()));

        A.CallTo(() => _consumer.Subscribe(
            A<string>._
        ));
        
        A.CallTo(() => _consumer.Consume(
            A<TimeSpan>._
        ))
            .Invokes((TimeSpan _) =>
        {
            consumerBuilder.PartitionAssignmentHandler(_consumer, [
                new TopicPartition("Test", 0),
                new TopicPartition("Test", 1)
            ]);
        })
            .Returns(new ConsumeResult<Ignore, TestClass>()
            {
                Partition = 0,
                Topic = "Test",
                Message = new Message<Ignore, TestClass>()
                {
                    Value = new TestClass()
                }
            });
        
        var topicConsumer = new AsyncTopicConsumer<Ignore, TestClass>("consumerName",
            new TopicConsumerConfiguration<Ignore, TestClass>()
            {
                PartitionsAssignedHandler = null,
                PartitionsDeAssignedHandler = null,
                Topics = ["Test"],
                KafkaConsumerConfig = new ConsumerConfig(),
                KeyDeserializer = null,
                ValueDeserializer = null,
                PrefetchCountPerPartition = 10,
                HeadersDeserializer = null,
                Partitions = null,
            }, 
            consumerBuilder,
            (_, _) => ValueTask.FromResult(_partitionConsumer),
        new Logger<AsyncTopicConsumer<Ignore, TestClass>>(new NullLoggerFactory()));
        
        var consumerTask = topicConsumer.StartConsumingAsync(CancellationToken.None);

        await partitionConsumerTellTask.Task;
        await Assert.ThrowsAsync<Exception>(() => consumerTask);

        A.CallTo(() => _partitionConsumer.StopAsync()).MustHaveHappened(2, Times.Exactly);
    }
    
    private class TestConsumerBuilder : IConsumerBuilder<Ignore, TestClass>
    {
        public IDeserializer<TestClass> ValueDeserializer { get; private set; }
        public IDeserializer<Ignore> KeyDeserializer { get; private set; }

        public Action<IConsumer<Ignore, TestClass>, List<TopicPartition>> PartitionAssignmentHandler
        {
            get;
            private set;
        }

        public Action<IConsumer<Ignore, TestClass>, List<TopicPartitionOffset>> PartitionsLostHandler
        {
            get;
            private set;
        }

        public Action<IConsumer<Ignore, TestClass>, List<TopicPartitionOffset>> PartitionsRevokedHandler
        {
            get;
            private set;
        }

        public Action<IConsumer<Ignore, TestClass>, string> StatisticsHandler { get; private set; }

        private readonly IConsumer<Ignore, TestClass> _consumer;

        public TestConsumerBuilder(IConsumer<Ignore, TestClass> consumer)
        {
            _consumer = consumer;
        }

        public IConsumer<Ignore, TestClass> Build() => _consumer;

        public IConsumerBuilder<Ignore, TestClass> SetValueDeserializer(IDeserializer<TestClass> deserializer)
        {
            ValueDeserializer = deserializer;
            return this;
        }

        public IConsumerBuilder<Ignore, TestClass> SetKeyDeserializer(IDeserializer<Ignore> deserializer)
        {
            KeyDeserializer = deserializer;
            return this;
        }

        public IConsumerBuilder<Ignore, TestClass> SetPartitionsAssignedHandler(
            Action<IConsumer<Ignore, TestClass>, List<TopicPartition>> partitionAssignmentHandler)
        {
            PartitionAssignmentHandler = partitionAssignmentHandler;
            return this;
        }

        public IConsumerBuilder<Ignore, TestClass> SetPartitionsLostHandler(
            Action<IConsumer<Ignore, TestClass>, List<TopicPartitionOffset>> partitionsLostHandler)
        {
            PartitionsLostHandler = partitionsLostHandler;
            return this;
        }

        public IConsumerBuilder<Ignore, TestClass> SetPartitionsRevokedHandler(
            Action<IConsumer<Ignore, TestClass>, List<TopicPartitionOffset>> partitionsRevokedHandler)
        {
            PartitionsRevokedHandler = partitionsRevokedHandler;
            return this;
        }

        public IConsumerBuilder<Ignore, TestClass> SetStatisticsHandler(
            Action<IConsumer<Ignore, TestClass>, string> statisticsHandler)
        {
            StatisticsHandler = statisticsHandler;
            return this;
        }
    }
}