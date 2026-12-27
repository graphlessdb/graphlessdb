using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.DynamoDB.Storage.Services.Tests;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.FileBased;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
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
}
