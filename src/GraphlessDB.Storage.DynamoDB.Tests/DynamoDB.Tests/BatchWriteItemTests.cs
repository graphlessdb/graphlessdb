using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Domain.Graph;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Tests
{
    [TestClass]
    public sealed class BatchWriteItemTests
    {
#pragma warning disable CA1852 // Reason: DispatchProxy makes a subclass at run time.
        private class BusyDynamoDB : DispatchProxy
#pragma warning restore CA1852
        {
            public int TimesBusy { get; set; }

            public List<BatchWriteItemRequest> Requests { get; } = [];

            public List<string> Done { get; } = [];

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                var request = (BatchWriteItemRequest)args![0]!;
                Requests.Add(request);
                var writes = request.RequestItems.SelectMany(t => t.Value.Select(w => (Table: t.Key, Write: w))).ToList();
                Assert.IsTrue(writes.Count is > 0 and <= 25, "DynamoDB refuses any other number");
                var done = Requests.Count > TimesBusy ? writes.Count : Math.Min(1, writes.Count - 1);
                Done.AddRange(writes.Take(done).Select(w => $"{w.Table}/{w.Write.DeleteRequest.Key["id"].S}"));
                return Task.FromResult(new BatchWriteItemResponse
                {
                    UnprocessedItems = writes.Skip(done).GroupBy(w => w.Table, w => w.Write).ToDictionary(g => g.Key, g => g.ToList())
                });
            }
        }

        private static (IAmazonDynamoDB Client, BusyDynamoDB DynamoDB) Create(int timesBusy)
        {
            var client = DispatchProxy.Create<IAmazonDynamoDB, BusyDynamoDB>();
            var dynamoDB = (BusyDynamoDB)(object)client;
            dynamoDB.TimesBusy = timesBusy;
            return (client, dynamoDB);
        }

        private static BatchWriteItemRequest Deletes(params (string Table, int Count)[] tables)
        {
            return new BatchWriteItemRequest
            {
                RequestItems = tables.ToDictionary(t => t.Table, t => Enumerable
                    .Range(0, t.Count)
                    .Select(i => new WriteRequest(new DeleteRequest(new Dictionary<string, AttributeValue> { ["id"] = new($"{i}") })))
                    .ToList()),
                ReturnConsumedCapacity = ReturnConsumedCapacity.TOTAL,
                ReturnItemCollectionMetrics = ReturnItemCollectionMetrics.SIZE,
            };
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task Bug140BusyDynamoDBIsGivenTimeBeforeEachRetry()
        {
            var (client, dynamoDB) = Create(3);
            var clock = new TestClock();
            await client.BatchWriteItemAsync(Deletes(("t", 10)), new BatchWriteItemOptions(25, clock), CancellationToken.None);

            Assert.AreEqual(4, dynamoDB.Requests.Count);
            CollectionAssert.AreEqual(Enumerable.Range(0, 10).Select(i => $"t/{i}").ToList(), dynamoDB.Done, "Only the rest is sent again");
            Assert.AreEqual("25 50 100", string.Join(" ", clock.Waits.Select(w => w.TotalMilliseconds)));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task Bug140RetriesEndIfDynamoDBStaysBusy()
        {
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(15), TimeProvider.System);
            var (client, dynamoDB) = Create(int.MaxValue);
            await Assert.ThrowsExceptionAsync<GraphlessDBThroughputExceededException>(
                () => client.BatchWriteItemAsync(Deletes(("t", 1)), new BatchWriteItemOptions(25, new TestClock()), cancellation.Token));
            Assert.AreEqual(8, dynamoDB.Requests.Count);
        }

        [TestMethod]
        public void TheOptionsKeepTheirClockOrUseTheOneOfTheSystem()
        {
            var clock = new TestClock();
            var options = new BatchWriteItemOptions(3, clock);
            Assert.AreEqual(3, options.BatchSize);
            Assert.AreSame(clock, options.TimeProvider);
            Assert.AreEqual(25, BatchWriteItemOptions.Default.BatchSize);
            Assert.AreSame(TimeProvider.System, BatchWriteItemOptions.Default.TimeProvider);
        }

        [TestMethod]
        [DataRow(1)]
        [DataRow(2)]
        [DataRow(3)]
        [DataRow(25)]
        [DataRow(100)]
        public void EveryWriteIsInOneBatch(int batchSize)
        {
            foreach (var (a, b) in new[] { (0, 0), (1, 0), (0, 1), (2, 1), (3, 3), (25, 0), (26, 24), (30, 31) })
            {
                var request = Deletes(("a", a), ("b", b));
                var batches = request.ToBatchedRequests(batchSize);

                foreach (var table in new[] { "a", "b" })
                {
                    CollectionAssert.AreEqual(
                        request.RequestItems[table],
                        batches.SelectMany(r => r.RequestItems.GetValueOrDefault(table) ?? []).ToList());
                }

                var sizes = batches.Select(r => r.RequestItems.Sum(t => t.Value.Count)).ToList();
                Assert.AreEqual((a + b + batchSize - 1) / batchSize, batches.Count);
                Assert.IsTrue(sizes.SkipLast(1).All(s => s == batchSize) && sizes.All(s => s > 0));
                Assert.IsTrue(batches.All(r => r.RequestItems.Values.All(w => w.Count > 0)));
                Assert.IsTrue(batches.All(r => r.ReturnConsumedCapacity == ReturnConsumedCapacity.TOTAL
                    && r.ReturnItemCollectionMetrics == ReturnItemCollectionMetrics.SIZE));
            }
        }
    }
}
