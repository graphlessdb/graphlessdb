/**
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
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.DynamoDB;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services.DynamoDB;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Which items the integrity check reports, for every kind of predicate, and the exact requests it makes.
    /// </summary>
    [TestClass]
    public sealed class IntegrityCaseTests
    {
        private static readonly string Type = new HasType("g", "User", "a").ToString();
        private static readonly string Blob = new HasBlob("g", "User", 1).ToString();
        private static readonly string Prop = new HasProp("g", "User", "Name", "x", "a").ToString();
        private static readonly string In = new HasInEdge("g", "User", "Likes", "a", "b").ToString();
        private static readonly string InProp = new HasInEdgeProp("g", "User", "Likes", "Date", "1", "a", "b").ToString();
        private static readonly string Out = new HasOutEdge("g", "User", "Likes", "b", "a").ToString();
        private static readonly string OutProp = new HasOutEdgeProp("g", "User", "Likes", "Date", "1", "b", "a").ToString();

        private readonly List<string> _requests = [];

        private static RDFTriple Item(string subject, string predicate) => new(subject, predicate, " ", "", "0", null);

        // Each page but the last has a key for the next
        private AmazonDynamoDBRDFTripleIntegrityChecker Checker(params RDFTriple[][] pages) => Checker([], pages);

        private AmazonDynamoDBRDFTripleIntegrityChecker Checker(EdgeSchema[] edges, RDFTriple[][] pages)
        {
            var mapper = new AmazonDynamoDBRDFTripleItemService();
            var client = Fake.Of<IAmazonDynamoDB>((_, args) =>
            {
                if (args[0] is BatchWriteItemRequest write)
                {
                    _requests.Add($"delete {write.RequestItems["t"].Count}");
                    return Task.FromResult(new BatchWriteItemResponse());
                }

                var scan = (ScanRequest)args[0]!;
                var page = scan.Limit == 1000 ? int.Parse(scan.ExclusiveStartKey?.GetValueOrDefault("Subject")?.S ?? "0", null) : _requests.Count(r => r.StartsWith("scan", StringComparison.Ordinal));
                _requests.Add($"scan {scan.TableName} {scan.Limit} {scan.ConsistentRead} from {page}");
                return Task.FromResult(new ScanResponse
                {
                    Items = [.. pages.ElementAtOrDefault(page)?.Select(mapper.ToAttributeMap) ?? []],
                    LastEvaluatedKey = page + 1 < pages.Length ? new() { ["Subject"] = new($"{page + 1}") } : [],
                });
            });
            return new AmazonDynamoDBRDFTripleIntegrityChecker(
                Fake.Of<IGraphSettingsService>((_, _) => new GraphSettings("t", "g", 1, "", "")),
                Fake.Of<IAmazonDynamoDBKeyService>((_, args) => Task.FromResult((ImmutableDictionary<string, AttributeValue>)args[1]!)),
                client,
                mapper,
                Fake.Of<IGraphSchemaService>((_, _) => Task.FromResult(new GraphSchema(["User"], ["User"], [.. edges], edges.ToImmutableDictionary(e => e.Name)))));
        }

        private static string Show(IEnumerable<RDFTriple> items) => string.Join(" ", items.Select(i => $"{i.Subject}:{i.Predicate}").Order(StringComparer.Ordinal));

        [TestMethod]
        public async Task EveryPropertyAndEdgeOfAMissingNodeIsReported()
        {
            foreach (var predicate in new[] { Prop, In, InProp, Out, OutProp })
            {
                // Its other items are not, and nor are those of a node that is there
                var report = await Checker([Item("a", Blob), Item("a", predicate), Item("b", Type), Item("b", Prop)]).CheckIntegrityAsync(default);
                Assert.AreEqual($"a:{predicate}", Show(report.RdfTriplesWithNoMatchingLiveInstance));
                Assert.IsTrue(report.RdfTriplesWithNoMatchingTargetLiveInstance.IsEmpty);
            }

            Assert.IsTrue((await Checker([Item("a", Blob)]).CheckIntegrityAsync(default)).RdfTriplesWithNoMatchingLiveInstance.IsEmpty);
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task EveryEdgeToAMissingNodeIsReported(bool isTargetLive)
        {
            foreach (var predicate in new[] { In, InProp, Out, OutProp })
            {
                var report = await Checker([Item("a", Type), Item("a", Prop), Item("a", predicate), Item("b", isTargetLive ? Type : Blob)]).CheckIntegrityAsync(default);
                Assert.AreEqual(isTargetLive ? "" : $"a:{predicate}", Show(report.RdfTriplesWithNoMatchingTargetLiveInstance));
                Assert.IsTrue(report.RdfTriplesWithNoMatchingLiveInstance.IsEmpty);
            }
        }

        [TestMethod]
        public async Task OnlyNodesThatAreThereHaveTheirTypeChecked()
        {
            var unknown = new HasType("g", "Other", "a").ToString();
            var report = await Checker([Item("a", unknown), Item("b", new HasBlob("g", "Other", 1).ToString()), Item("c", Type)]).CheckIntegrityAsync(default);
            var error = report.NodeIntegrityErrors.Single();
            Assert.AreEqual("NodeType 'Other' is not valid", error.Errors.Single().Message);
        }

        [TestMethod]
        public async Task EdgesAreCountedByTheirType()
        {
            var other = new HasInEdge("g", "User", "Follows", "a", "b").ToString();
            EdgeSchema[] edges = [
                new("Likes", "User", EdgeCardinality.ZeroOrOne, "User", EdgeCardinality.ZeroOrMany),
                new("Follows", "User", EdgeCardinality.ZeroOrOne, "User", EdgeCardinality.ZeroOrMany),
            ];
            Assert.IsTrue((await Checker(edges, [[Item("a", Type), Item("a", In), Item("a", other), Item("b", Type)]]).CheckIntegrityAsync(default)).NodeIntegrityErrors.IsEmpty);
            var third = new HasInEdge("g", "User", "Likes", "a", "c").ToString();
            var report = await Checker(edges, [[Item("a", Type), Item("a", In), Item("a", other), Item("a", third), Item("b", Type), Item("c", Type)]]).CheckIntegrityAsync(default);
            Assert.AreEqual("Too many 'Likes' edges", report.NodeIntegrityErrors.Single().Errors.Single().Message);
        }

        [TestMethod]
        public async Task EveryPageIsRead()
        {
            var report = await Checker([Item("a", Prop)], [], [Item("b", Prop)]).CheckIntegrityAsync(default);
            Assert.AreEqual($"a:{Prop} b:{Prop}", Show(report.RdfTriplesWithNoMatchingLiveInstance));
            Assert.AreEqual("scan t 1000 True from 0, scan t 1000 True from 1, scan t 1000 True from 2", string.Join(", ", _requests));
        }

        [TestMethod]
        public async Task ItemsAreClearedInBatches()
        {
            await Checker([Item("a", Type), Item("a", Prop)], [Item("b", Prop)]).ClearAllDataAsync(default);
            Assert.AreEqual("scan t 25 True from 0, delete 2, scan t 25 True from 1, delete 1, scan t 25 True from 2", string.Join(", ", _requests));
        }

        [TestMethod]
        public async Task NothingIsAskedForOnceItIsCancelled()
        {
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => Checker([]).CheckIntegrityAsync(new CancellationToken(true)));
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => Checker([]).ClearAllDataAsync(new CancellationToken(true)));
            Assert.AreEqual(0, _requests.Count);
        }
    }
}
