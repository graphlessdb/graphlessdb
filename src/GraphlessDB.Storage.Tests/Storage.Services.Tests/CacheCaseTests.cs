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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Storage.Services.Tests
{
    /// <summary>
    /// Which reads the cache makes, and how, after others and after writes, including those that are made at the same time.
    /// src/Verification/Cache.dfy proves that what it returns is never older than what was seen before.
    /// </summary>
    [TestClass]
    public sealed class CacheCaseTests
    {
        private const string Table = "t";
        private const string Bad = "\ud800";
        private const string Good = "\ufffd";

        private readonly Store _store = new();
        private readonly CachedRDFTripleStore _cache;

        public CacheCaseTests()
        {
            _cache = new CachedRDFTripleStore(_store, new ConcurrentMemoryCache());
        }

        private static RDFTriple Item(string subject, string predicate, string value = "")
        {
            return new(subject, predicate, "", value, "0", null);
        }

        private async Task<string> GetAsync(string keys, bool isConsistent = false)
        {
            var response = await _cache.GetRDFTriplesAsync(
                new GetRDFTriplesRequest(Table, [.. keys.Split(' ').Select(k => new RDFTripleKey(k[..^1], k[^1..]))], isConsistent), default);
            return string.Join(" ", response.Items.Select(i => i?.Object ?? "-"));
        }

        private async Task<string> QueryAsync(string subject, bool isConsistent = false, bool isUncached = false)
        {
            var response = await _cache.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, subject, "", null, true, 9, isConsistent, isUncached), default);
            return string.Join(" ", response.Items.Select(i => i.Object));
        }

        private async Task<string> QueryPartitionAsync(bool isConsistent = false)
        {
            var response = await _cache.QueryRDFTriplesByPartitionAndPredicateAsync(
                new QueryRDFTriplesByPartitionAndPredicateRequest(Table, "0", "", null, true, 9, isConsistent, false), default);
            return string.Join(" ", response.Items.Select(i => i.Object));
        }

        private async Task<string> ScanAsync(bool isConsistent = false)
        {
            var response = await _cache.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, null, 9, isConsistent, false), default);
            return string.Join(" ", response.Items.Select(i => i.Object));
        }

        private Task<WriteRDFTriplesResponse> PutAsync(string subject, string predicate, string value)
        {
            return _cache.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", false, [WriteRDFTriple.Create(new AddRDFTriple(Table, Item(subject, predicate, value)))]), default);
        }

        // The requests that reached the store since the last time
        private void AssertRequests(params string[] expected)
        {
            Assert.AreEqual(string.Join(", ", expected), string.Join(", ", _store.Requests));
            _store.Requests.Clear();
        }

        [TestMethod]
        public async Task HalfCharactersAreReplacedInEveryRequest()
        {
            var key = new RDFTripleKey(Bad, Bad);
            await _cache.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [key], false), default);
            await _cache.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, Bad, Bad, key, true, 9, false, false), default);
            await _cache.QueryRDFTriplesByPartitionAndPredicateAsync(
                new QueryRDFTriplesByPartitionAndPredicateRequest(Table, Bad, Bad, new RDFTripleKeyWithPartition(Bad, Bad, Bad), true, 9, false, false), default);
            await _cache.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, key, 9, false, false), default);
            await PutAsync(Bad, Bad, Bad);
            AssertRequests($"get {Good}{Good}", $"query {Good} {Good} {Good}{Good}", $"partition {Good} {Good} {Good}{Good}{Good}", $"scan {Good}{Good}", $"write {Good}{Good} {Good}");
        }

        [TestMethod]
        public async Task HouseKeepingIsRunByTheStore()
        {
            await _cache.RunHouseKeepingAsync(default);
            AssertRequests("housekeeping");
        }

        [TestMethod]
        public async Task ItemsAreReadOnceUntilTheyAreWritten()
        {
            await PutAsync("a", "1", "x");
            await PutAsync("b", "1", "y");
            _store.Requests.Clear();
            Assert.AreEqual("x -", await GetAsync("a1 c1"));
            Assert.AreEqual("x -", await GetAsync("a1 c1"));
            // One that was written here is read consistently, and then so is the whole request
            AssertRequests("get a1 c1 consistent", "get ");

            Assert.AreEqual("- x y -", await GetAsync("d1 a1 b1 c1"));
            AssertRequests("get d1 b1 consistent");
            Assert.AreEqual("-", await GetAsync("e1"));
            AssertRequests("get e1");
            Assert.AreEqual("- x", await GetAsync("e1 a1", true));
            AssertRequests("get e1 a1 consistent");
            Assert.AreEqual("- -", await GetAsync("f1 g1"));
            AssertRequests("get f1 g1");
            Assert.AreEqual("-", await GetAsync("h1", true));
            AssertRequests("get h1 consistent");

            await PutAsync("a", "1", "z");
            AssertRequests("write a1 z");
            Assert.AreEqual("z y", await GetAsync("a1 b1"));
            AssertRequests("get a1 consistent");
        }

        [TestMethod]
        public async Task QueriesAreReadOnceUntilTheirSubjectIsWritten()
        {
            Assert.AreEqual("", await QueryAsync("a"));
            Assert.AreEqual("", await QueryAsync("b"));
            AssertRequests("query a", "query b");
            Assert.AreEqual("", await QueryAsync("a", false, true));
            Assert.AreEqual("", await QueryAsync("a", true));
            AssertRequests("query a consistent uncached", "query a consistent");

            await PutAsync("a", "1", "x");
            Assert.AreEqual("", await QueryAsync("b"));
            Assert.AreEqual("x", await QueryAsync("a"));
            Assert.AreEqual("x", await QueryAsync("a"));
            Assert.AreEqual("", await QueryAsync("c"));
            AssertRequests("write a1 x", "query a consistent", "query c");

            // Written before it was read
            await PutAsync("d", "1", "y");
            Assert.AreEqual("y", await QueryAsync("d"));
            AssertRequests("write d1 y", "query d consistent");
        }

        [TestMethod]
        public async Task ScansAndPartitionsAreReadOnceUntilAnythingIsWritten()
        {
            for (var i = 0; i < 2; i++)
            {
                Assert.AreEqual("", await ScanAsync());
                Assert.AreEqual("", await QueryPartitionAsync());
            }

            AssertRequests("scan", "partition 0");
            await PutAsync("a", "1", "x");
            for (var i = 0; i < 2; i++)
            {
                Assert.AreEqual("x", await ScanAsync());
                Assert.AreEqual("x", await QueryPartitionAsync());
            }

            // The index cannot be read consistently
            AssertRequests("write a1 x", "scan consistent", "partition 0");
            Assert.AreEqual("x", await ScanAsync(true));
            Assert.AreEqual("x", await QueryPartitionAsync(true));
            AssertRequests("scan consistent", "partition 0 consistent");
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task TwoReadsAtTheSameTimeAreOnlyRememberedIfTheyAreTheSame(bool isSame)
        {
            await _store.PutAsync("a", "1", "x");
            var first = _store.Hold();
            var reads = new[] { GetAsync("a1"), QueryAsync("a"), ScanAsync(), QueryPartitionAsync() };
            if (!isSame)
            {
                await _store.PutAsync("a", "1", "y");
            }

            _store.LetOthersGo();
            var others = await Task.WhenAll(GetAsync("a1"), QueryAsync("a"), ScanAsync(), QueryPartitionAsync());
            first.SetResult();
            Assert.AreEqual("x x x x", string.Join(" ", await Task.WhenAll(reads)));
            Assert.AreEqual(isSame ? "x x x x" : "y y y y", string.Join(" ", others));
            AssertRequests("get a1", "query a", "scan", "partition 0", "get a1", "query a", "scan", "partition 0");

            // It is not known which is newer, so it is read again
            await Task.WhenAll(GetAsync("a1"), QueryAsync("a"), ScanAsync(), QueryPartitionAsync());
            AssertRequests(isSame ? ["get "] : ["get a1 consistent", "query a consistent", "scan consistent", "partition 0"]);
        }

        [TestMethod]
        public async Task AReadThatBeganBeforeAWriteIsNotRemembered()
        {
            // They have been read before, so what is known about them changes twice
            await _store.PutAsync("a", "1", "x");
            await Task.WhenAll(GetAsync("a1"), QueryAsync("a"), ScanAsync());
            var held = _store.Hold();
            var reads = new[] { GetAsync("a1", true), QueryAsync("a", true), ScanAsync(true) };
            await PutAsync("a", "1", "y");
            held.SetResult();
            Assert.AreEqual("x x x", string.Join(" ", await Task.WhenAll(reads)));
            _store.Requests.Clear();
            Assert.AreEqual("y y y", string.Join(" ", await Task.WhenAll(GetAsync("a1"), QueryAsync("a"), ScanAsync())));
            AssertRequests("get a1 consistent", "query a consistent", "scan consistent");
        }

        [TestMethod]
        public async Task AFailedWriteAlsoMakesItReadAgain()
        {
            await Task.WhenAll(GetAsync("a1"), QueryAsync("a"));
            _store.FailWrites = true;
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => PutAsync("a", "1", "x"));
            _store.Requests.Clear();
            Assert.AreEqual("x x", string.Join(" ", await Task.WhenAll(GetAsync("a1"), QueryAsync("a"))));
            AssertRequests("get a1 consistent", "query a consistent");
        }

        // Answers with what there was when it was asked, but those that are held only when they are let go
        private sealed class Store : IRDFTripleStore<StoreType.Data>
        {
            private readonly SortedDictionary<string, RDFTriple> _items = [with(StringComparer.Ordinal)];
            private TaskCompletionSource? _held;

            public List<string> Requests { get; } = [];

            public bool FailWrites { get; set; }

            public TaskCompletionSource Hold()
            {
                return _held = new TaskCompletionSource();
            }

            public void LetOthersGo()
            {
                _held = null;
            }

            public Task PutAsync(string subject, string predicate, string value)
            {
                _items[subject + predicate] = Item(subject, predicate, value);
                _held = null;
                return Task.CompletedTask;
            }

            private async Task<T> AnswerAsync<T>(string request, bool isConsistent, bool isUncached, T answer)
            {
                Requests.Add($"{request}{(isConsistent ? " consistent" : "")}{(isUncached ? " uncached" : "")}");
                if (_held != null)
                {
                    var held = _held;
                    await held.Task;
                }

                return answer;
            }

            public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return AnswerAsync($"get {string.Join(" ", request.Keys.Select(k => k.Subject + k.Predicate))}", request.ConsistentRead, false,
                                new GetRDFTriplesResponse([.. request.Keys.Select(k => _items.GetValueOrDefault(k.Subject + k.Predicate))], RDFTripleStoreConsumedCapacity.None()));
            }

            private QueryRDFTriplesResponse Query(Func<RDFTriple, bool> predicate)
            {
                return new([.. _items.Values.Where(predicate)], false, RDFTripleStoreConsumedCapacity.None());
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return AnswerAsync($"query {request.Subject} {request.PredicateBeginsWith} {request.ExclusiveStartKey?.Subject}{request.ExclusiveStartKey?.Predicate}".Trim(),
                                request.ConsistentRead, request.DisableInconsistentCacheRead, Query(i => i.Subject == request.Subject));
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
                QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
            {
                return AnswerAsync($"partition {request.Partition} {request.PredicateBeginsWith} {request.ExclusiveStartKey?.Subject}{request.ExclusiveStartKey?.Predicate}{request.ExclusiveStartKey?.Partition}".Trim(),
                                request.ConsistentRead, false, Query(i => i.Partition == request.Partition));
            }

            public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return AnswerAsync($"scan {request.ExclusiveStartKey?.Subject}{request.ExclusiveStartKey?.Predicate}".Trim(), request.ConsistentRead, false,
                                new ScanRDFTriplesResponse([.. _items.Values], false, RDFTripleStoreConsumedCapacity.None()));
            }

            public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
            {
                Requests.Add("housekeeping");
                return Task.CompletedTask;
            }

            public async Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                var item = request.Items.Single().Add!.Item;
                Requests.Add($"write {item.Subject}{item.Predicate} {item.Object}");
                await PutAsync(item.Subject, item.Predicate, item.Object);
                return FailWrites
                    ? throw new GraphlessDBOperationException("It was made, but it is said to have failed")
                    : new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None());
            }
        }
    }

    [TestClass]
    public sealed class OneAtATimeTests
    {
        [TestMethod]
        [Timeout(30000)]
        public async Task ActionsAreRunOneAtATime()
        {
            using var turns = new OneAtATime();
            var (first, log) = (new TaskCompletionSource(), new List<string>());
            var one = turns.RunAsync(async () =>
            {
                log.Add("1 begins");
                await first.Task;
                log.Add("1 ends");
            }, default);
            var two = turns.RunAsync(() =>
            {
                log.Add("2");
                return Task.CompletedTask;
            }, default);
            first.SetResult();
            await Task.WhenAll(one, two);
            Assert.AreEqual("1 begins, 1 ends, 2", string.Join(", ", log));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task OneThatAnActionAsksForIsNotRunUntilTheActionHasEnded()
        {
            using var turns = new OneAtATime();
            var (ended, log) = (new TaskCompletionSource(), new List<string>());
            Task Add(string name)
            {
                return turns.RunAsync(() =>
            {
                log.Add(name);
                return Task.CompletedTask;
            }, default);
            }

            // It goes on after the action has ended, and by then can have a turn of its own
            Task? later = null;
            await turns.RunAsync(async () =>
            {
                await Add("within");
                later = Task.Run(async () =>
                {
                    await ended.Task;
                    await Add("after");
                });
            }, default);
            ended.SetResult();
            await later!;
            Assert.AreEqual("after", string.Join(", ", log));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task NothingIsRunOnceItIsCancelledOrDisposed()
        {
            var turns = new OneAtATime();
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => turns.RunAsync(() => throw new NotSupportedException(), new CancellationToken(true)));
            turns.Dispose();
            await Assert.ThrowsExceptionAsync<ObjectDisposedException>(() => turns.RunAsync(() => throw new NotSupportedException(), default));
        }
    }
}
