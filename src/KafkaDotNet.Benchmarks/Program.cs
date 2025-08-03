// See https://aka.ms/new-console-template for more information

using BenchmarkDotNet.Running;
using KafkaDotNet.Benchmarks.Consumer.BatchAccumulator;
using KafkaDotNet.Benchmarks.Consumer.BatchAccumulator.Async;
using KafkaDotNet.Benchmarks.Consumer.PartitionCommitter.Async;

BenchmarkRunner.Run<AsyncBatchAccumulatorBenchmark>();
BenchmarkRunner.Run<AsyncPartitionEventCommitterBenchmark>();