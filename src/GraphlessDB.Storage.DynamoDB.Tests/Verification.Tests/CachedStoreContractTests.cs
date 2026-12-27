using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.DynamoDB.Storage.Services.Tests;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    public sealed class CachedStoreContractTests : StoreContractTests
    {
        private readonly PausingStore _data = new(InMemoryStoreContractTests.Create(Table));
        private CachedRDFTripleStore? _store;

        private protected override IRDFTripleStore Store => _store ??= new CachedRDFTripleStore(_data, new ConcurrentMemoryCache());

        public static IEnumerable<object[]> Seeds => Enumerable.Range(0, 20).Select(i => new object[] { i });

        [TestMethod]
        [DynamicData(nameof(Seeds))]
        public async Task CachedStoreBehavesLikeTheInMemoryStore(int seed)
        {
            await StoreComparison.RunAsync(InMemoryStoreContractTests.Create(Table), Store, Table, seed, withScans: true);
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Bug58FailedWriteForgetsWhatItWasBasedOn(bool wasWritten)
        {
            await WriteAsync(Add("a", version: new VersionDetail(1, 0)));
            Assert.AreEqual(0, await CachedEdgesVersionAsync());

            await _data.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("other", false, [Increment("a", VersionDetailCondition.None)]), Token);
            if (wasWritten)
            {
                _data.AfterWrite = () => throw new GraphlessDBInternalServerErrorException("Lost");
                await Assert.ThrowsExceptionAsync<GraphlessDBInternalServerErrorException>(() => WriteAsync(Check("a")));
            }
            else
            {
                await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => WriteAsync(Increment("a", new VersionDetailCondition(1, 0))));
            }

            Assert.AreEqual(1, await CachedEdgesVersionAsync(), "Trying again would fail in the same way");
        }

        [TestMethod]
        public async Task Bug59QueriesDoNotGoBackInTime()
        {
            var bySubject = new QueryRDFTriplesRequest(Table, KeyOf("a").Subject, "a", null, true, 10, false, false);
            var byPartition = new QueryRDFTriplesByPartitionAndPredicateRequest(Table, KeyOf("a").Subject, "a", null, true, 10, false, false);
            var scan = new ScanRDFTriplesRequest(Table, null, 10, false, false);
            Assert.AreEqual(0, (await Store.QueryRDFTriplesAsync(bySubject, Token)).Items.Count);
            Assert.AreEqual(0, (await Store.QueryRDFTriplesByPartitionAndPredicateAsync(byPartition, Token)).Items.Count);
            Assert.AreEqual(0, (await Store.ScanRDFTriplesAsync(scan, Token)).Items.Count);
            await WriteAsync(Add("a"));

            Assert.AreEqual(1, (await Store.QueryRDFTriplesAsync(bySubject with { DisableInconsistentCacheRead = true }, Token)).Items.Count);
            Assert.AreEqual(1, (await Store.QueryRDFTriplesByPartitionAndPredicateAsync(byPartition with { DisableInconsistentCacheRead = true }, Token)).Items.Count);
            Assert.AreEqual(1, (await Store.ScanRDFTriplesAsync(scan with { DisableInconsistentCacheRead = true }, Token)).Items.Count);

            Assert.AreEqual(1, (await Store.QueryRDFTriplesAsync(bySubject, Token)).Items.Count);
            Assert.AreEqual(1, (await Store.QueryRDFTriplesByPartitionAndPredicateAsync(byPartition, Token)).Items.Count);
            Assert.AreEqual(1, (await Store.ScanRDFTriplesAsync(scan, Token)).Items.Count);
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Bug60SlowReadDoesNotHideALaterWrite(bool consistentRead)
        {
            await WriteAsync(Add("a", version: new VersionDetail(1, 0)));

            _data.AfterRead = async () =>
            {
                _data.AfterRead = null;
                await WriteAsync(Increment("a", VersionDetailCondition.None));
            };
            await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], consistentRead), Token);

            Assert.AreEqual(1, await CachedEdgesVersionAsync());
        }

        [TestMethod]
        public async Task Bug128QueriesSeeWritesInTheSameScope()
        {
            Assert.AreEqual("0,0,0", await CountAsync());
            await WriteAsync(Add("a"));
            Assert.AreEqual("1,1,1", await CountAsync());
            await WriteAsync(Add("ab"));
            Assert.AreEqual("2,2,2", await CountAsync());
        }

        [TestMethod]
        public async Task Bug128SlowQueryDoesNotHideALaterWrite()
        {
            _data.AfterRead = async () =>
            {
                _data.AfterRead = null;
                await WriteAsync(Add("a"));
            };
            await CountAsync();
            Assert.AreEqual("1,1,1", await CountAsync());
        }

        [TestMethod]
        public async Task Bug129WritesAreSeenIfReadsLag()
        {
            var store = CreateLaggingStore(1);
            var get = new GetRDFTriplesRequest(Table, [KeyOf("a")], false);
            var query = new QueryRDFTriplesRequest(Table, KeyOf("a").Subject, "a", null, true, 10, false, false);
            var scan = new ScanRDFTriplesRequest(Table, null, 10, false, false);
            await store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("1", false, [Add("a")]), Token);
            Assert.IsNotNull((await store.GetRDFTriplesAsync(get, Token)).Items.Single());
            Assert.AreEqual(1, (await store.QueryRDFTriplesAsync(query, Token)).Items.Count);
            Assert.AreEqual(1, (await store.ScanRDFTriplesAsync(scan, Token)).Items.Count);
        }

        [TestMethod]
        public async Task Bug129SlowReadDoesNotReplaceANewerOne()
        {
            await WriteAsync(Add("a", version: new VersionDetail(1, 0)));

            _data.AfterRead = async () =>
            {
                _data.AfterRead = null;
                await _data.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("other", false, [Increment("a", VersionDetailCondition.None)]), Token);
                await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], true), Token);
            };
            await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], true), Token);
            Assert.AreEqual(1, await CachedEdgesVersionAsync());
        }

        [TestMethod]
        [DynamicData(nameof(Seeds))]
        public async Task Bug129ScopesNeverGoBackInTime(int seed)
        {
            var random = new Random(seed);
            for (var run = 0; run < 100; run++)
            {
                var waiting = new List<TaskCompletionSource>();
                Task PauseAsync()
                {
                    waiting.Add(new TaskCompletionSource());
                    return waiting[^1].Task;
                }

                var data = InMemoryStoreContractTests.Create(Table, random.Next(4));
                var store = new CachedRDFTripleStore(new PausingStore(data) { AfterRead = PauseAsync, AfterWriteAsync = PauseAsync }, new ConcurrentMemoryCache());
                var get = new GetRDFTriplesRequest(Table, [KeyOf("a")], true);
                var query = new QueryRDFTriplesRequest(Table, KeyOf("a").Subject, "a", null, true, 10, true, false);
                var increment = new WriteRDFTriplesRequest("1", false, [Increment("a", VersionDetailCondition.None)]);

                var (seenByGet, seenByQuery) = (-1, -1);
                await data.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("0", false, [Add("a", version: new VersionDetail(0, 0))]), Token);
                async Task CallAsync()
                {
                    for (var call = 0; call < 6; call++)
                    {
                        var (getFloor, queryFloor, consistentRead) = (seenByGet, seenByQuery, random.Next(3) == 0);
                        switch (random.Next(6))
                        {
                            case 0:
                                await store.WriteRDFTriplesAsync(increment, Token);
                                seenByGet = EdgesVersion((await data.GetRDFTriplesAsync(get, Token)).Items);
                                seenByQuery = seenByGet;
                                break;
                            case 1:
                                await data.WriteRDFTriplesAsync(increment, Token);
                                break;
                            case 2 or 3:
                                var queried = EdgesVersion((await store.QueryRDFTriplesAsync(query with { ConsistentRead = consistentRead }, Token)).Items);
                                Assert.IsTrue(queried >= queryFloor, $"Run {run}: a query found {queried} after {queryFloor}");
                                seenByQuery = Math.Max(seenByQuery, queried);
                                break;
                            default:
                                var read = EdgesVersion((await store.GetRDFTriplesAsync(get with { ConsistentRead = consistentRead }, Token)).Items);
                                Assert.IsTrue(read >= getFloor, $"Run {run}: {read} was read after {getFloor}");
                                seenByGet = Math.Max(seenByGet, read);
                                break;
                        }
                    }
                }

                var calls = Task.WhenAll(CallAsync(), CallAsync(), CallAsync());
                while (waiting.Count > 0)
                {
                    var next = waiting[random.Next(waiting.Count)];
                    waiting.Remove(next);
                    next.SetResult();
                }

                await calls;
            }
        }

        private static int EdgesVersion(IEnumerable<RDFTriple?> items)
        {
            return items.SingleOrDefault()?.VersionDetail?.AllEdgesVersion ?? -1;
        }

        private static CachedRDFTripleStore CreateLaggingStore(int writesBehind)
        {
            return new CachedRDFTripleStore(InMemoryStoreContractTests.Create(Table, writesBehind), new ConcurrentMemoryCache());
        }

        private async Task<string> CountAsync()
        {
            var subject = KeyOf("a").Subject;
            var bySubject = await Store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, subject, "a", null, true, 10, false, false), Token);
            var byPartition = await Store.QueryRDFTriplesByPartitionAndPredicateAsync(
                new QueryRDFTriplesByPartitionAndPredicateRequest(Table, subject, "a", null, true, 10, false, false), Token);
            var scan = await Store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, null, 10, false, false), Token);
            return $"{bySubject.Items.Count},{byPartition.Items.Count},{scan.Items.Count}";
        }

        private async Task<int?> CachedEdgesVersionAsync()
        {
            var response = await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], false), Token);
            return response.Items.Single()?.VersionDetail?.AllEdgesVersion;
        }
    }
}
