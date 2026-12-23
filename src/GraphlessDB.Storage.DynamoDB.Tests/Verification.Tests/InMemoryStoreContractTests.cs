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

        internal static InMemoryRDFTripleStore Create(string table)
        {
            var options = Options.Create(new GraphOptions { TableName = table, GraphName = "graph", PartitionCount = 1 });
            return new InMemoryRDFTripleStore(options, new InMemoryRDFEventReader(options));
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

        private async Task<int?> CachedEdgesVersionAsync()
        {
            var response = await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf("a")], false), Token);
            return response.Items.Single()?.VersionDetail?.AllEdgesVersion;
        }
    }
}
