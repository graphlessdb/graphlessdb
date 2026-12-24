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
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// What StoreContract.dfy says that a store does, checked on each of them. Tests are named after the bugs in
    /// src/Verification/BUGS.md.
    /// </summary>
    public abstract class StoreContractTests
    {
        public TestContext TestContext { get; set; } = null!;

        protected CancellationToken Token => TestContext.CancellationTokenSource.Token;

        protected static string Table { get; } = $"graph-{Guid.NewGuid():N}";

        private const string Half = "a\ud83d";

        private const string Replaced = "a\ufffd";

        // Tests share a table on DynamoDB
        private readonly string _run = Guid.NewGuid().ToString("N");

        private protected abstract IRDFTripleStore Store { get; }

        [TestMethod]
        public async Task Bug20FailedWriteChangesNothing()
        {
            await WriteAsync(Add("a"));
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(
                () => WriteAsync(Add("b"), Delete("a", VersionDetailCondition.None), Add("a2"), Check("missing")));

            Assert.AreEqual("a", await ShowAsync("a", "a2", "b"));
        }

        [TestMethod]
        public async Task Bug48IncrementHonoursItsCondition()
        {
            await WriteAsync(Add("a", version: new VersionDetail(1, 5)));
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => WriteAsync(Increment("a", new VersionDetailCondition(null, 4))));
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => WriteAsync(Increment("a", new VersionDetailCondition(2, null))));
            Assert.AreEqual(5, await EdgesVersionAsync("a"));

            await WriteAsync(Increment("a", new VersionDetailCondition(1, 5)));
            Assert.AreEqual(6, await EdgesVersionAsync("a"));
        }

        [TestMethod]
        public async Task Bug49DeletesWithoutATransactionCanBeRepeated()
        {
            await WriteAsync(Add("a"), Add("b"));
            var deletes = new WriteRDFTriplesRequest(
                Guid.NewGuid().ToString(), true, [Delete("a", VersionDetailCondition.None), Delete("missing", VersionDetailCondition.None), Delete("b", VersionDetailCondition.None)]);
            await Store.WriteRDFTriplesAsync(deletes, Token);
            await Store.WriteRDFTriplesAsync(deletes, Token);

            Assert.AreEqual(string.Empty, await ShowAsync("a", "b"));
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Bug51PagingContinuesIfTheLastItemIsDeleted(bool forward)
        {
            await WriteAsync(Add("a"), Add("b"), Add("c"), Add("d"));
            var expected = forward ? "a,b,c,d" : "d,c,b,a";

            // ClearAsync deletes what it has read before reading more, for example
            foreach (var byPartition in new[] { false, true })
            {
                await DeleteAllAsync();
                await WriteAsync(Add("a"), Add("b"), Add("c"), Add("d"));
                var read = new List<string>();
                RDFTriple? last = null;
                for (var hasNextPage = true; hasNextPage;)
                {
                    (var items, hasNextPage) = await QueryAsync(byPartition, last, forward, 1);
                    last = items.Single();
                    read.Add(last.Predicate);
                    await WriteAsync(Delete(last.Predicate, VersionDetailCondition.None));
                    Assert.IsTrue(read.Count <= 4, "The pages never end");
                }

                Assert.AreEqual(expected, string.Join(",", read));
            }
        }

        [TestMethod]
        public async Task Bug52UpdateMovesAnItemToItsNewPartition()
        {
            await WriteAsync(Add("a"));
            var moved = Item("a") with { Partition = _run + "-other" };
            await WriteAsync(WriteRDFTriple.Create(new UpdateRDFTriple(Table, moved, VersionDetailCondition.None)));

            Assert.AreEqual(0, (await QueryAsync(true, null, true, 10)).Items.Count);
            var response = await Store.QueryRDFTriplesByPartitionAndPredicateAsync(
                new QueryRDFTriplesByPartitionAndPredicateRequest(Table, moved.Partition, "a", null, true, 10, true, true), Token);
            Assert.AreEqual(moved, response.Items.Single());
        }

        [TestMethod]
        [DataRow(null)]
        [DataRow(5)]
        public async Task Bug54EdgesVersionIsSetToTheOneGiven(int? expectedVersion)
        {
            await WriteAsync(Add("a", version: new VersionDetail(1, 5)));
            await WriteAsync(WriteRDFTriple.Create(new UpdateRDFTripleAllEdgesVersion(Table, KeyOf("a"), new VersionDetailCondition(null, expectedVersion), 10)));

            Assert.AreEqual(10, await EdgesVersionAsync("a"));
        }

        [TestMethod]
        public async Task Bug56KeysCanBeRepeated()
        {
            await WriteAsync(Add("a"));
            foreach (var consistentRead in new[] { true, false })
            {
                var response = await Store.GetRDFTriplesAsync(
                    new GetRDFTriplesRequest(Table, [KeyOf("a"), KeyOf("b"), KeyOf("a"), KeyOf("b")], consistentRead), Token);
                Assert.AreEqual("a,,a,", string.Join(",", response.Items.Select(i => i?.Predicate)));
            }
        }

        [TestMethod]
        public async Task Bug62EmptyValuesCanBeStored()
        {
            await WriteAsync(Add("a", string.Empty));
            var response = await Store.QueryRDFTriplesAsync(
                new QueryRDFTriplesRequest(Table, KeyOf("a").Subject, string.Empty, null, true, 5, true, true), Token);
            Assert.AreEqual(string.Empty, response.Items.Single().Object);
        }

        [TestMethod]
        public async Task ItemCannotBeWrittenTwiceInOneRequest()
        {
            await WriteAsync(Add("a"));
            await AssertInvalidAsync(() => WriteAsync(Check("a"), Delete("a", VersionDetailCondition.None)));
            Assert.AreEqual("a", await ShowAsync("a"));
        }

        // DynamoDB is sent UTF-8, in which half of a character becomes U+FFFD
        [TestMethod]
        [DataRow("Increment")]
        [DataRow("Set")]
        [DataRow("Check")]
        public async Task Bug142HalfACharacterIsTheSameInEveryWrite(string kind)
        {
            await WriteAsync(Add(Half, version: new VersionDetail(1, 5)));
            await WriteAsync(kind switch
            {
                "Increment" => Increment(Half, new VersionDetailCondition(1, 5)),
                "Set" => WriteRDFTriple.Create(new UpdateRDFTripleAllEdgesVersion(Table, KeyOf(Half), new VersionDetailCondition(1, 5), 6)),
                _ => Check(Half),
            });

            foreach (var predicate in new[] { Half, Replaced })
            {
                Assert.AreEqual(kind == "Check" ? 5 : 6, await EdgesVersionAsync(predicate));
            }
        }

        [TestMethod]
        public async Task Bug142HalfACharacterDoesNotHideAnItemWrittenTwice()
        {
            await WriteAsync(Add(Half));
            await AssertInvalidAsync(() => WriteAsync(Check(Half), Delete(Replaced, VersionDetailCondition.None)));
            Assert.AreEqual(Replaced, await ShowAsync(Replaced));
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Bug142HalfACharacterCanBeQueried(bool byPartition)
        {
            await WriteAsync(Add(Half + "1"), Add(Half + "2"), Add(Half + "3"));
            var after = Item(Half + "1");
            var response = byPartition
                ? await Store.QueryRDFTriplesByPartitionAndPredicateAsync(
                    new QueryRDFTriplesByPartitionAndPredicateRequest(
                        Table, _run, Half, new RDFTripleKeyWithPartition(_run, after.Predicate, _run), true, 5, true, true), Token)
                : await Store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, _run, Half, after.AsKey(), true, 5, true, true), Token);
            Assert.AreEqual($"{Replaced}2,{Replaced}3", string.Join(",", response.Items.Select(i => i.Predicate)));
        }

        [TestMethod]
        public async Task Bug142HalfACharacterInAPartitionIsReplaced()
        {
            await WriteAsync(WriteRDFTriple.Create(new AddRDFTriple(Table, Item("a") with { Partition = _run + Half })));
            foreach (var partition in new[] { _run + Half, _run + Replaced })
            {
                var response = await Store.QueryRDFTriplesByPartitionAndPredicateAsync(
                    new QueryRDFTriplesByPartitionAndPredicateRequest(Table, partition, "a", null, true, 5, true, true), Token);
                Assert.AreEqual(_run + Replaced, response.Items.Single().Partition);
            }
        }

        [TestMethod]
        public async Task Bug143HalfACharacterIsReadAsItWasWritten()
        {
            await WriteAsync(Add("b"), Add(Half, version: new VersionDetail(1, 5)));
            Assert.AreEqual("b", await ReadAsync("b"));
            Assert.AreEqual($"b,{Replaced}", await ReadAsync("b", Half));

            // Whichever way it is written, a read that need not be consistent sees what this scope wrote
            Assert.AreEqual(Replaced, await ReadAsync(Replaced));
            await WriteAsync(Delete(Half, VersionDetailCondition.None));
            Assert.AreEqual(string.Empty, await ReadAsync(Replaced));

            async Task<string> ReadAsync(params string[] predicates)
            {
                var response = await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [.. predicates.Select(KeyOf)], false), Token);
                return string.Join(",", response.Items.OfType<RDFTriple>().Select(i => i.Predicate));
            }
        }

        [TestMethod]
        public async Task TableMustExist()
        {
            await Assert.ThrowsExceptionAsync<GraphlessDBResourceNotFoundException>(
                () => Store.GetRDFTriplesAsync(new GetRDFTriplesRequest("missing", [KeyOf("a")], true), Token));
        }

        protected static async Task AssertInvalidAsync(Func<Task> call)
        {
            try
            {
                await call();
            }
            catch (Exception ex) when (ex is GraphlessDBOperationException or Amazon.DynamoDBv2.AmazonDynamoDBException)
            {
                return;
            }

            Assert.Fail("The request was accepted");
        }

        protected RDFTripleKey KeyOf(string predicate)
        {
            return new RDFTripleKey(_run, predicate);
        }

        protected RDFTriple Item(string predicate, string value = "value", VersionDetail? version = null)
        {
            return new RDFTriple(_run, predicate, " ", value, _run, version);
        }

        protected WriteRDFTriple Add(string predicate, string value = "value", VersionDetail? version = null)
        {
            return WriteRDFTriple.Create(new AddRDFTriple(Table, Item(predicate, value, version)));
        }

        protected WriteRDFTriple Delete(string predicate, VersionDetailCondition condition)
        {
            return WriteRDFTriple.Create(new DeleteRDFTriple(Table, KeyOf(predicate), condition));
        }

        protected WriteRDFTriple Increment(string predicate, VersionDetailCondition condition)
        {
            return WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion(Table, KeyOf(predicate), condition));
        }

        protected WriteRDFTriple Check(string predicate)
        {
            return WriteRDFTriple.Create(new CheckRDFTripleVersion(Table, KeyOf(predicate), VersionDetailCondition.None));
        }

        protected Task WriteAsync(params WriteRDFTriple[] writes)
        {
            return Store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest(Guid.NewGuid().ToString(), false, [.. writes]), Token);
        }

        protected async Task<string> ShowAsync(params string[] predicates)
        {
            var response = await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [.. predicates.Select(KeyOf)], true), Token);
            return string.Join(",", response.Items.OfType<RDFTriple>().Select(i => i.Predicate));
        }

        protected async Task<int?> EdgesVersionAsync(string predicate)
        {
            var response = await Store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [KeyOf(predicate)], true), Token);
            return response.Items.Single()?.VersionDetail?.AllEdgesVersion;
        }

        private async Task<(ImmutableList<RDFTriple> Items, bool HasNextPage)> QueryAsync(bool byPartition, RDFTriple? after, bool forward, int limit)
        {
            var response = byPartition
                ? await Store.QueryRDFTriplesByPartitionAndPredicateAsync(
                    new QueryRDFTriplesByPartitionAndPredicateRequest(
                        Table, _run, string.Empty, after == null ? null : new RDFTripleKeyWithPartition(_run, after.Predicate, _run), forward, limit, true, true), Token)
                : await Store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, _run, string.Empty, after?.AsKey(), forward, limit, true, true), Token);
            return (response.Items, response.HasNextPage);
        }

        private Task<WriteRDFTriplesResponse> DeleteAllAsync()
        {
            return Store.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest(Guid.NewGuid().ToString(), true, [.. "abcd".Select(c => Delete(c.ToString(), VersionDetailCondition.None))]), Token);
        }
    }
}
