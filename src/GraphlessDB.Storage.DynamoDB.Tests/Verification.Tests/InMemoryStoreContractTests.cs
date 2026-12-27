using System;
using System.Linq;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    public sealed class InMemoryStoreContractTests : StoreContractTests
    {
        private protected override IRDFTripleStore Store { get; } = Create(Table);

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
}
