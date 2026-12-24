/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.FileBased;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    public sealed class InMemoryStoreContractTests : StoreContractTests
    {
        private protected override IRDFTripleStore Store { get; } = Create(Table);

        // As DynamoDB can, so that the tests which use this show what would happen there
        [TestMethod]
        public async Task ReadsLagIfAskedTo()
        {
            var store = Create(Table, 2);
            foreach (var predicate in new[] { "a1", "a2", "a3" })
            {
                await store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest(predicate, false, [Add(predicate)]), Token);
            }

            var subject = KeyOf("a1").Subject;
            foreach (var (consistentRead, expected) in new[] { (true, 3), (false, 1) })
            {
                var get = await store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a1"), KeyOf("a2"), KeyOf("a3")], consistentRead), Token);
                Assert.AreEqual(expected, get.Items.Count(item => item != null));
                var query = await store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, subject, "a", null, true, 10, consistentRead, false), Token);
                Assert.AreEqual(expected, query.Items.Count);
                var scan = await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, null, 10, consistentRead, false), Token);
                Assert.AreEqual(expected, scan.Items.Count);

                // The index lags, whatever was asked for
                var byPartition = await store.QueryRDFTriplesByPartitionAndPredicateAsync(
                    new QueryRDFTriplesByPartitionAndPredicateRequest(Table, subject, "a", null, true, 10, consistentRead, false), Token);
                Assert.AreEqual(1, byPartition.Items.Count);
            }
        }

        internal static InMemoryRDFTripleStore Create(string table, int writesBehind = 0)
        {
            var options = Options.Create(new GraphOptions { TableName = table, GraphName = "graph", PartitionCount = 1 });
            return new InMemoryRDFTripleStore(
                options,
                new InMemoryRDFEventReader(options),
                Options.Create(new InMemoryRDFTripleStoreOptions { WritesBehind = writesBehind }));
        }
    }

    [TestClass]
    public sealed class FileBasedStoreContractTests : StoreContractTests, IDisposable
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
        private FileBasedRDFTripleStore? _store;

        private protected override IRDFTripleStore Store => _store ??= Create();

        public static IEnumerable<object[]> Seeds => Enumerable.Range(0, 20).Select(i => new object[] { i });

        public void Dispose()
        {
            if (Directory.Exists(_directory))
            {
                Directory.Delete(_directory, true);
            }
        }

        [TestMethod]
        [DynamicData(nameof(Seeds))]
        public async Task FileStoreBehavesLikeTheInMemoryStore(int seed)
        {
            await StoreComparison.RunAsync(InMemoryStoreContractTests.Create(Table), Store, Table, seed, withScans: true);
        }

        [TestMethod]
        public async Task Bug50ScanContinuesFromTheCursor()
        {
            await WriteAsync(Add("a"), Add("b"), Add("c"));
            var read = new List<string>();
            RDFTripleKey? start = null;
            for (var hasNextPage = true; hasNextPage;)
            {
                var response = await Store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, start, 2, true, true), Token);
                read.AddRange(response.Items.Select(i => i.Predicate));
                start = response.Items[^1].AsKey();
                hasNextPage = response.HasNextPage;
                Assert.IsTrue(read.Count <= 3, "The pages never end");
            }

            Assert.AreEqual("a,b,c", string.Join(",", read));
        }

        [TestMethod]
        [DataRow("{\"Subject\":\"s")]
        [DataRow("null")]
        [DataRow("{}")]
        public async Task Bug53DamagedFileIsReportedAndKept(string damagedLine)
        {
            await WriteAsync(Add("a"), Add("b"));
            var file = Path.Combine(_directory, "data", "partition-0.jsonl");
            var damaged = await File.ReadAllTextAsync(file, Token) + damagedLine;
            await File.WriteAllTextAsync(file, damaged, Token);

            // Otherwise the next write would delete for good what could not be read
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => ShowAsync("a", "b"));
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => WriteAsync(Add("c")));
            Assert.AreEqual(damaged, await File.ReadAllTextAsync(file, Token));
        }

        [TestMethod]
        public async Task ItemsAreKeptWhenTheStoreIsOpenedAgain()
        {
            await WriteAsync(Add("a", "line\nbreak \u2028 \ud83d\ude00", new VersionDetail(1, 2)));
            _store = Create();
            var response = await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], true), Token);
            Assert.AreEqual(Item("a", "line\nbreak \u2028 \ud83d\ude00", new VersionDetail(1, 2)), response.Items.Single());
        }

        private FileBasedRDFTripleStore Create()
        {
            var options = Options.Create(new GraphOptions { TableName = Table, GraphName = "graph", PartitionCount = 1 });
            return new FileBasedRDFTripleStore(
                options, Options.Create(new FileBasedRDFTripleStoreOptions { StoragePath = _directory }), new FileBasedRDFEventReader(options));
        }
    }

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

            // Another process changes it, or the write is made but its response is lost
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

            // The write is made after the read, but before the read returns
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

            // Another process writes after the first read, and another call in the scope sees it before that one returns
            _data.AfterRead = async () =>
            {
                _data.AfterRead = null;
                await _data.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("other", false, [Increment("a", VersionDetailCondition.None)]), Token);
                await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], true), Token);
            };
            await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], true), Token);
            Assert.AreEqual(1, await CachedEdgesVersionAsync());
        }

        // Several calls at once in a scope, while another process writes, in every order that the seeds lead to
        [TestMethod]
        [DynamicData(nameof(Seeds))]
        public async Task Bug129ScopesNeverGoBackInTime(int seed)
        {
#pragma warning disable CA5394 // Not used for security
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

                // The newest that each kind of read must return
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
                                seenByGet = seenByQuery = EdgesVersion((await data.GetRDFTriplesAsync(get, Token)).Items);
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
#pragma warning restore CA5394
        }

        private static int EdgesVersion(IEnumerable<RDFTriple?> items)
        {
            // It may not have been there yet
            return items.SingleOrDefault()?.VersionDetail?.AllEdgesVersion ?? -1;
        }

        private static CachedRDFTripleStore CreateLaggingStore(int writesBehind)
        {
            return new CachedRDFTripleStore(InMemoryStoreContractTests.Create(Table, writesBehind), new ConcurrentMemoryCache());
        }

        // By subject, by partition, and in a scan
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
