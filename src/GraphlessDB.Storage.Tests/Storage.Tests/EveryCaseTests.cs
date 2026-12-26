/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.FileBased;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Storage.Tests
{
    /// <summary>
    /// The tests that src/Verification/LEDGER.csv names for the files that it says are Tested, which cover every case of each.
    /// </summary>
    [TestClass]
    public sealed class EveryCaseTests
    {
        private const string Half = "a\ud83db";
        private const string Replaced = "a\ufffdb";

        private static readonly string[] s_subjects = ["s", "t", "\ue000", "\U0001F600"];
        private static readonly VersionDetailCondition s_anyVersion = VersionDetailCondition.None;

        private static WriteRDFTriple[] EveryWrite(string table, RDFTriple item, VersionDetailCondition condition)
        {
            return
            [
                WriteRDFTriple.Create(new AddRDFTriple(table, item)),
                WriteRDFTriple.Create(new UpdateRDFTriple(table, item, condition)),
                WriteRDFTriple.Create(new DeleteRDFTriple(table, item.AsKey(), condition)),
                WriteRDFTriple.Create(new UpdateRDFTripleAllEdgesVersion(table, item.AsKey(), condition, 9)),
                WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion(table, item.AsKey(), condition)),
                WriteRDFTriple.Create(new CheckRDFTripleVersion(table, item.AsKey(), condition)),
            ];
        }

        private static WriteRDFTriplesRequest Request(params WriteRDFTriple[] items)
        {
            return new WriteRDFTriplesRequest("token", false, [.. items]);
        }

        [TestMethod]
        public void EveryRequestIsMadeWellFormed()
        {
            RDFTriple Item(string text)
            {
                return new(text + "s", text + "p", text + "i", text + "o", text + "q", new VersionDetail(1, 2));
            }

            RDFTripleKeyWithPartition PartitionKey(string text)
            {
                return new(text + "s", text + "p", text + "q");
            }

            var get = new GetRDFTriplesRequest("t", [Item(Half).AsKey(), Item("x").AsKey()], true).ToWellFormed();
            CollectionAssert.AreEqual(new[] { Item(Replaced).AsKey(), Item("x").AsKey() }, get.Keys);
            Assert.IsTrue(get.TableName == "t" && get.ConsistentRead);

            Assert.AreEqual(
                new ScanRDFTriplesRequest("t", Item(Replaced).AsKey(), 3, true, false),
                new ScanRDFTriplesRequest("t", Item(Half).AsKey(), 3, true, false).ToWellFormed());
            Assert.AreEqual(
                new QueryRDFTriplesRequest("t", Replaced + "s", Replaced + "p", Item(Replaced).AsKey(), true, 3, false, true),
                new QueryRDFTriplesRequest("t", Half + "s", Half + "p", Item(Half).AsKey(), true, 3, false, true).ToWellFormed());
            Assert.AreEqual(
                new QueryRDFTriplesByPartitionAndPredicateRequest("t", Replaced + "q", Replaced + "p", PartitionKey(Replaced), true, 3, false, true),
                new QueryRDFTriplesByPartitionAndPredicateRequest("t", Half + "q", Half + "p", PartitionKey(Half), true, 3, false, true).ToWellFormed());

            // Without a start
            var scan = new ScanRDFTriplesRequest("t", null, 3, true, false);
            var query = new QueryRDFTriplesRequest("t", "s", "p", null, true, 3, false, true);
            var byPartition = new QueryRDFTriplesByPartitionAndPredicateRequest("t", "q", "p", null, true, 3, false, true);
            Assert.AreEqual(scan, scan.ToWellFormed());
            Assert.AreEqual(query, query.ToWellFormed());
            Assert.AreEqual(byPartition, byPartition.ToWellFormed());

            var condition = new VersionDetailCondition(1, 2);
            var nothing = new WriteRDFTriple(null, null, null, null, null, null);
            var write = Request([.. EveryWrite("t", Item(Half), condition), nothing]).ToWellFormed();
            CollectionAssert.AreEqual(EveryWrite("t", Item(Replaced), condition).Append(nothing).ToList(), write.Items);
            Assert.IsTrue(write.ClientRequestToken == "token" && !write.DisableTransaction);
        }

        [TestMethod]
        public void EveryKindOfWriteGivesItsTableAndKey()
        {
            static RDFTriple Item(string predicate)
            {
                return new("s", predicate, " ", "o", "q", null);
            }

            var writes = EveryWrite("t", Item("p"), s_anyVersion);
            foreach (var write in writes)
            {
                Assert.AreEqual(("t", new RDFTripleKey("s", "p")), write.GetTableNameAndKey());
                foreach (var other in writes)
                {
                    Assert.ThrowsException<GraphlessDBOperationException>(() => Request(write, other).CheckItemsAreDistinct());
                }

                Request(write, EveryWrite("other", Item("p"), s_anyVersion)[0], EveryWrite("t", Item("p2"), s_anyVersion)[0]).CheckItemsAreDistinct();
            }

            Request().CheckItemsAreDistinct();
            Assert.ThrowsException<NotSupportedException>(() => new WriteRDFTriple(null, null, null, null, null, null).GetTableNameAndKey());
        }

        [TestMethod]
        public void EveryPartOfAPredicateIsFound()
        {
            // The first two parts can be empty too
            Assert.AreEqual(("c", "d"), (Predicate.ParseTypeName("a##c#d"), Predicate.ParsePropName("a##c#d")));
            Assert.AreEqual(("c", "d"), (Predicate.ParseTypeName("##c#d"), Predicate.ParsePropName("##c#d")));
            foreach (var type in new[] { "Type", "T", "" })
            {
                foreach (var property in new[] { "Property", "P", "" })
                {
                    Assert.AreEqual(type, Predicate.ParseTypeName($"has#graph#{type}"));
                    foreach (var rest in new[] { "", "#", "#value", "#value#id" })
                    {
                        Assert.AreEqual(type, Predicate.ParseTypeName($"has#graph#{type}#{property}{rest}"));
                        Assert.AreEqual(property, Predicate.ParsePropName($"has#graph#{type}#{property}{rest}"));
                    }
                }
            }
        }

        [TestMethod]
        public async Task EveryAmountOfConsumedCapacityIsCounted()
        {
            foreach (var total in new IRDFTripleStoreConsumedCapacity[]
            {
                new InMemoryRDFTripleStoreConsumedCapacity(), new FileBasedRDFTripleStoreConsumedCapacity(),
            })
            {
                Assert.AreEqual(new RDFTripleStoreConsumedCapacity(0, 0, 0), total.GetConsumedCapacity());
                total.AddConsumedCapacity(new RDFTripleStoreConsumedCapacity(1, 2, 4));
                total.AddConsumedCapacity(new RDFTripleStoreConsumedCapacity(8, 16, 32));
                Assert.AreEqual(new RDFTripleStoreConsumedCapacity(9, 18, 36), total.GetConsumedCapacity());
                total.ResetConsumedCapacity();
                Assert.AreEqual(new RDFTripleStoreConsumedCapacity(0, 0, 0), total.GetConsumedCapacity());

                // At once
                await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
                {
                    for (var i = 0; i < 10000; i++)
                    {
                        total.AddConsumedCapacity(new RDFTripleStoreConsumedCapacity(1, 2, 3));
                    }
                })));
                Assert.AreEqual(new RDFTripleStoreConsumedCapacity(80000, 160000, 240000), total.GetConsumedCapacity());
            }

            Assert.AreEqual(new RDFTripleStoreConsumedCapacity(0, 0, 0), FileBasedRDFTripleStoreConsumedCapacity.None());
        }

        [TestMethod]
        [DataRow(0)]
        [DataRow(2)]
        [DataRow(-1)]
        public void EveryInMemoryServiceIsRegistered(int writesBehind)
        {
            var services = new ServiceCollection()
                .AddGraphlessDBInMemoryStorage()
                .AddInMemoryRDFTripleStoreOptions(o => o.WritesBehind = writesBehind);
            foreach (var (service, implementation, lifetime) in new[]
            {
                (typeof(IRDFTripleStore), typeof(RDFTripleStore), ServiceLifetime.Scoped),
                (typeof(IRDFTripleStore<StoreType.Cached>), typeof(CachedRDFTripleStore), ServiceLifetime.Scoped),
                (typeof(IRDFTripleStore<StoreType.Data>), typeof(InMemoryRDFTripleStore), ServiceLifetime.Singleton),
                (typeof(IInMemoryRDFEventReader), typeof(InMemoryRDFEventReader), ServiceLifetime.Singleton),
                (typeof(IInMemoryNodeEventProcessor), typeof(InMemoryNodeEventProcessor), ServiceLifetime.Scoped),
            })
            {
                var descriptor = services.Single(s => s.ServiceType == service);
                Assert.AreEqual((implementation, lifetime), (descriptor.ImplementationType, descriptor.Lifetime));
            }

            using var provider = services.BuildServiceProvider();
            var options = provider.GetRequiredService<IOptions<InMemoryRDFTripleStoreOptions>>();
            if (writesBehind < 0)
            {
                Assert.ThrowsException<OptionsValidationException>(() => options.Value);
                return;
            }

            Assert.AreEqual(writesBehind, options.Value.WritesBehind);
        }

        [TestMethod]
        public void EveryWriteToATableHasItsEffect()
        {
            var other = new RDFTriple("s", "other", " ", "o", "q", null);
            var written = new RDFTriple("s", "p", "i2", "o2", "q2", new VersionDetail(7, 8));
            RDFTriple?[] stored = [null, new("s", "p", "i", "o", "q", null), new("s", "p", "i", "o", "q", new VersionDetail(1, 5))];
            foreach (var before in stored)
            {
                var items = before == null ? new[] { other } : [other, before];
                var table = InMemoryRDFTripleStoreTable.Create("t", items);
                foreach (var node in new int?[] { null, 1, 2 })
                {
                    foreach (var edges in new int?[] { null, 5, 6 })
                    {
                        var writes = EveryWrite("t", written, new VersionDetailCondition(node, edges));
                        var version = before?.VersionDetail;
                        var holds = before != null && (node == null || node == version?.NodeVersion) && (edges == null || edges == version?.AllEdgesVersion);
                        RDFTriple WithEdges(int value)
                        {
                            return before! with { VersionDetail = version! with { AllEdgesVersion = value } };
                        }

                        Expect(writes[0], before == null, () => written);
                        Expect(writes[1], holds, () => written);
                        Expect(writes[2], holds, () => null);
                        Expect(writes[3], holds, () => WithEdges(9), version == null);
                        Expect(writes[4], holds, () => WithEdges(6), version == null);
                        Expect(writes[5], holds, () => before);

                        // Without a transaction, a delete has no condition, and nothing else is allowed
                        AssertItems(before == null ? items : [other], table.Write(Request(writes[2]) with { DisableTransaction = true }));
                        foreach (var write in writes.Where((_, i) => i != 2))
                        {
                            Assert.ThrowsException<NotSupportedException>(() => table.Write(Request(write) with { DisableTransaction = true }));
                        }

                        void Expect(WriteRDFTriple write, bool succeeds, Func<RDFTriple?> after, bool needsVersion = false)
                        {
                            var add = new RDFTriple("s", "added", " ", "o", "q", null);
                            var request = Request(WriteRDFTriple.Create(new AddRDFTriple("t", add)), write);
                            if (!succeeds)
                            {
                                Assert.ThrowsException<GraphlessDBConcurrencyException>(() => table.Write(request));
                            }
                            else if (needsVersion)
                            {
                                Assert.ThrowsException<GraphlessDBOperationException>(() => table.Write(request));
                            }
                            else
                            {
                                AssertItems(new[] { other, add, after() }.OfType<RDFTriple>(), table.Write(request));
                            }

                            // The table is replaced, never changed
                            AssertItems(items, table);
                        }
                    }
                }
            }

            var valid = InMemoryRDFTripleStoreTable.Create("t", []);
            Assert.ThrowsException<NotSupportedException>(() => valid.Write(Request(new WriteRDFTriple(null, null, null, null, null, null))));
            Assert.ThrowsException<GraphlessDBOperationException>(() => valid.Write(Request(EveryWrite("t", written, s_anyVersion)[..2])));
            Assert.ThrowsException<GraphlessDBResourceNotFoundException>(() => valid.Write(Request(EveryWrite("missing", written, s_anyVersion)[0])));
            Assert.ThrowsException<ArgumentException>(() => valid.Write(Request(EveryWrite("t", written with { Subject = " " }, s_anyVersion)[0])));

            // The first conflict says why
            var full = InMemoryRDFTripleStoreTable.Create("t", [other]);
            var (add, remove) = (WriteRDFTriple.Create(new AddRDFTriple("t", other)), WriteRDFTriple.Create(new DeleteRDFTriple("t", written.AsKey(), s_anyVersion)));
            Assert.AreEqual("Item already exists", Assert.ThrowsException<GraphlessDBConcurrencyException>(() => full.Write(Request(add, remove))).Message);
            Assert.AreEqual(
                "Item does not exist, or does not have the version expected",
                Assert.ThrowsException<GraphlessDBConcurrencyException>(() => full.Write(Request(remove, add))).Message);

            // In every index
            static void AssertItems(IEnumerable<RDFTriple> expected, InMemoryRDFTripleStoreTable table)
            {
                var sorted = expected.OrderBy(i => i.Predicate, StringComparer.Ordinal).ToList();
                CollectionAssert.AreEqual(sorted, table.Items.ToList());
                CollectionAssert.AreEqual(sorted, table.Get(new GetRDFTriplesRequest("t", [.. sorted.Select(i => i.AsKey())], true)).Items);
                foreach (var partition in new[] { "q", "q2" })
                {
                    var request = new QueryRDFTriplesByPartitionAndPredicateRequest("t", partition, "", null, true, 10, true, true);
                    CollectionAssert.AreEqual(sorted.Where(i => i.Partition == partition).ToList(), table.Query(request, CancellationToken.None).Items);
                }
            }
        }

        [TestMethod]
        public void EveryPageOfATableIsExact()
        {
            string[] predicates = ["a", "a#", "ab", "b", "\ue000", "\U0001F600"];
            var items = s_subjects
                .SelectMany(s => predicates.Select((p, i) => new RDFTriple(s, p, " ", s + p, i % 3 == 0 ? "x" : "y", null)))
                .ToImmutableList();
            var table = InMemoryRDFTripleStoreTable.Create("t", items.Reverse());
            var bySubject = items.OrderBy(i => Bytes(i.Subject), StringComparer.Ordinal).ThenBy(i => Bytes(i.Predicate), StringComparer.Ordinal).ToImmutableList();
            var byPredicate = items.OrderBy(i => Bytes(i.Predicate), StringComparer.Ordinal).ThenBy(i => Bytes(i.Subject), StringComparer.Ordinal).ToImmutableList();
            CollectionAssert.AreEqual(bySubject, table.Items.ToList());

            foreach (var limit in new[] { 0, 1, 2, 3, 100, int.MaxValue })
            {
                foreach (var start in bySubject.Select(i => i.AsKey()).Append(new RDFTripleKey("s", "aa")).Append(null))
                {
                    var after = bySubject.Where(i => start == null || Compare(i.AsKey(), start) > 0);
                    var scan = table.Scan(new ScanRDFTriplesRequest("t", start, limit, true, true), CancellationToken.None);
                    AssertPage(after, limit, scan.Items, scan.HasNextPage);
                }

                foreach (var forward in new[] { true, false })
                {
                    foreach (var prefix in new[] { "", "a", "a#", "ab", "c", "\U0001F600" })
                    {
                        foreach (var subject in new[] { "s", "\ue000", "missing" })
                        {
                            foreach (var start in predicates.Append("aa").Select(p => new RDFTripleKey(subject, p)).Append(null))
                            {
                                var request = new QueryRDFTriplesRequest("t", subject, prefix, start, forward, limit, true, true);
                                if (start != null && !start.Predicate.StartsWith(prefix, StringComparison.Ordinal))
                                {
                                    Assert.ThrowsException<GraphlessDBOperationException>(() => table.Query(request, CancellationToken.None));
                                    continue;
                                }

                                var matches = bySubject.Where(i => i.Subject == subject && i.Predicate.StartsWith(prefix, StringComparison.Ordinal)
                                    && (start == null || ((Compare(i.AsKey(), start) > 0) == forward && i.AsKey() != start)));
                                var response = table.Query(request, CancellationToken.None);
                                AssertPage(forward ? matches : matches.Reverse(), limit, response.Items, response.HasNextPage);
                            }
                        }

                        foreach (var partition in new[] { "x", "y", "missing" })
                        {
                            foreach (var start in items.Select(i => new RDFTripleKeyWithPartition(i.Subject, i.Predicate, partition)).Append(null))
                            {
                                var request = new QueryRDFTriplesByPartitionAndPredicateRequest("t", partition, prefix, start, forward, limit, true, true);
                                if (start != null && !start.Predicate.StartsWith(prefix, StringComparison.Ordinal))
                                {
                                    Assert.ThrowsException<GraphlessDBOperationException>(() => table.Query(request, CancellationToken.None));
                                    continue;
                                }

                                var startKey = start == null ? null : new RDFTripleKey(start.Predicate, start.Subject);
                                var matches = byPredicate.Where(i => i.Partition == partition && i.Predicate.StartsWith(prefix, StringComparison.Ordinal)
                                    && (startKey == null || Math.Sign(Compare(new RDFTripleKey(i.Predicate, i.Subject), startKey)) == (forward ? 1 : -1)));
                                var response = table.Query(request, CancellationToken.None);
                                AssertPage(forward ? matches : matches.Reverse(), limit, response.Items, response.HasNextPage);
                            }
                        }
                    }
                }
            }

            var otherPartition = new QueryRDFTriplesByPartitionAndPredicateRequest(
                "t", "x", "", new RDFTripleKeyWithPartition("s", "a", "y"), true, 1, true, true);
            Assert.ThrowsException<ArgumentException>(() => table.Query(otherPartition, CancellationToken.None));
            Assert.ThrowsException<ArgumentException>(
                () => table.Query(new QueryRDFTriplesRequest("t", " ", "", null, true, 1, true, true), CancellationToken.None));
            Assert.ThrowsException<ArgumentException>(() => table.Get(new GetRDFTriplesRequest("t", [new RDFTripleKey("", "p")], true)));
            Assert.ThrowsException<OperationCanceledException>(
                () => table.Scan(new ScanRDFTriplesRequest("t", null, 1, true, true), new CancellationToken(true)));

            // Of another table
            Assert.ThrowsException<GraphlessDBResourceNotFoundException>(() => table.Get(new GetRDFTriplesRequest("other", [], true)));
            Assert.ThrowsException<GraphlessDBResourceNotFoundException>(
                () => table.Scan(new ScanRDFTriplesRequest("other", null, 1, true, true), CancellationToken.None));
            Assert.ThrowsException<GraphlessDBResourceNotFoundException>(
                () => table.Query(new QueryRDFTriplesRequest("other", "s", "", null, true, 1, true, true), CancellationToken.None));
            Assert.ThrowsException<GraphlessDBResourceNotFoundException>(
                () => table.Query(new QueryRDFTriplesByPartitionAndPredicateRequest("other", "x", "", null, true, 1, true, true), CancellationToken.None));

            // Text of which the order is that of the bytes, whatever the library does
            static string Bytes(string text)
            {
                return string.Concat(Encoding.UTF8.GetBytes(text).Select(b => (char)(b + 1)));
            }

            static int Compare(RDFTripleKey a, RDFTripleKey b)
            {
                var subject = string.CompareOrdinal(Bytes(a.Subject), Bytes(b.Subject));
                return subject != 0 ? subject : string.CompareOrdinal(Bytes(a.Predicate), Bytes(b.Predicate));
            }

            static void AssertPage(IEnumerable<RDFTriple> matches, int limit, ImmutableList<RDFTriple> page, bool hasNextPage)
            {
                var expected = matches.ToList();
                CollectionAssert.AreEqual(expected.Take(limit).ToList(), page);
                Assert.AreEqual(expected.Count > limit, hasNextPage);
            }
        }
    }
}
