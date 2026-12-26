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
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.DynamoDB;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.DynamoDB;
using GraphlessDB.Storage.Services.FileBased;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Records what the stores and the integrity checker do, for TLC to check that StoreCalls.tla and KeySchemas.tla allow it.
    /// utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class StoreCallTraceTests
    {
        private const int RunCount = 80;

        // Of a condition or write in StoreCalls.tla
        private const int Missing = 0;
        private const int Placeholder = -1;
        private const int Any = -2;
        private const int Same = -3;

        public enum Kind
        {
            DynamoDB,
            IntegrityChecker,
            InMemory,
            InMemoryThatLags,
            FileBased,
        }

        internal static int FirstSeed => Environment.GetEnvironmentVariable("GRAPHLESSDB_TRACE_SEED") is { Length: > 0 } text
            ? int.Parse(text, CultureInfo.InvariantCulture)
            : 0;

        [TestMethod]
        [Timeout(120000)]
        [DataRow(Kind.DynamoDB)]
        [DataRow(Kind.IntegrityChecker)]
        [DataRow(Kind.InMemory)]
        [DataRow(Kind.InMemoryThatLags)]
        [DataRow(Kind.FileBased)]
        public async Task StoreRunsAreRecorded(Kind kind)
        {
            // At once, as most of the time is spent waiting to try again
            var recordings = Enumerable.Range(FirstSeed, RunCount).Select(seed => new Recording(seed, kind)).ToList();
            await Task.WhenAll(recordings.Select(r => r.RunAsync()));
            var runs = recordings.ConvertAll(r => r.Lines);

            var hasRequests = kind is Kind.DynamoDB or Kind.IntegrityChecker;
            await WriteAsync($"TraceStore{kind}", "TraceStoreCalls", runs, $$"""
                  Keys = {{{string.Join(", ", Enumerable.Range(1, Recording.GetKeyCount(kind)))}}}  Values = {}  Callers = {1, 2, 3}
                  Kinds = {}  MaxChanges = 100000  MaxRetries = 7  Design = "Fixed"
                  InOneStep = {{(hasRequests ? "FALSE" : "TRUE")}}  WritesBehind = {{(kind == Kind.InMemoryThatLags ? Recording.WritesBehind : 0)}}
                INVARIANTS PagesHaveOnlyItems PagesMissNothing GetsAreOfTheCall RemovesAreDone WritesAreWhole ClearedIsEmpty
                """);
            AssertCovers(runs, kind switch
            {
                Kind.DynamoDB => ["Other", "BeginPage", "Read", "Page", "BeginBatches", "Ask", "Got", "Removed", "GaveUp", "BeginWrite", "Commit", "Wrote", "Refused"],
                Kind.IntegrityChecker => ["Other", "BeginPage", "Read", "Page", "BeginBatches", "Ask", "Removed", "GaveUp", "BeginClear", "Scan", "Cleared"],
                Kind.InMemory or Kind.InMemoryThatLags or Kind.FileBased => ["BeginPage", "Page", "BeginBatches", "Got", "Removed", "BeginWrite", "Wrote", "Refused"],
                _ => throw new NotSupportedException(),
            });
        }

        [TestMethod]
        [Timeout(120000)]
        public async Task KeySchemaRunsAreRecorded()
        {
            var recordings = Enumerable.Range(FirstSeed, RunCount).Select(seed => new KeyRecording(seed)).ToList();
            await Task.WhenAll(recordings.Select(r => r.RunAsync()));
            var runs = recordings.ConvertAll(r => r.Lines);

            await WriteAsync("TraceTableKeys", "TraceKeySchemas", runs, """
                  Callers = {1, 2, 3}  Tables = {1, 2}  MaxFailures = 100000  Waits = TRUE  KeysOf <- RecordedKeys
                INVARIANTS AskedOnce FoundIsKnown
                """, $"RecordedKeys == <<{string.Join(", ", KeyRecording.Tables.Select(t => $"{{{Quote(t.Keys)}}}"))}>>");
            AssertCovers(runs, "Call", "Ask", "Answer", "Fail", "Return", "Failed");
        }

        private static string Quote(IEnumerable<string> values)
        {
            return string.Join(", ", values.Select(v => $"\"{v}\""));
        }

        internal static void AssertCovers(List<List<string>> runs, params string[] kinds)
        {
            foreach (var kind in kinds)
            {
                Assert.IsTrue(runs.Any(run => run.Any(l => l.Contains($"kind |-> \"{kind}\"", StringComparison.Ordinal))), $"There was no {kind}");
            }
        }

        internal static async Task WriteAsync(string name, string specification, List<List<string>> runs, string config, string definitions = "")
        {
            if (Environment.GetEnvironmentVariable("GRAPHLESSDB_TRACE_DIRECTORY") is not { Length: > 0 } directory)
            {
                return;
            }

            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.tla"), $"""
                ---- MODULE {name} ----
                EXTENDS {specification}
                {definitions}
                RecordedRuns == TLCEval(<<
                {string.Join(",\n", runs.Select(run => $"<<{string.Join(",\n", run)}>>"))}>>)
                ====

                """);
            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.cfg"), $"""
                \* Module: {name}
                SPECIFICATION TraceSpec
                CONSTANTS
                  Runs <- RecordedRuns
                {config}
                CONSTRAINT Follow
                POSTCONDITION EveryRunIsAllowed
                CHECK_DEADLOCK FALSE

                """);
        }

        /// <summary>
        /// Calls the handler with each request, which other requests can come between.
        /// </summary>
#pragma warning disable CA1852 // DispatchProxy generates a subclass at run time
        private class Client : DispatchProxy
#pragma warning restore CA1852
        {
            private Func<object, CancellationToken, Task<object>> _handleAsync = null!;

            public static IAmazonDynamoDBWithTransactions Create(Func<object, CancellationToken, Task<object>> handleAsync)
            {
                var client = Create<IAmazonDynamoDBWithTransactions, Client>();
                ((Client)(object)client)._handleAsync = handleAsync;
                return client;
            }

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                return typeof(Client)
                    .GetMethod(nameof(SendAsync), BindingFlags.NonPublic | BindingFlags.Instance)!
                    .MakeGenericMethod(targetMethod!.ReturnType.GetGenericArguments())
                    .Invoke(this, [args![0], args.OfType<CancellationToken>().Single()]);
            }

            private async Task<TResponse> SendAsync<TResponse>(object request, CancellationToken cancellationToken)
            {
                await Task.Yield();
                var response = (TResponse)await _handleAsync(request, cancellationToken);
                await Task.Yield();
                return response;
            }
        }

        private sealed class StoreOptions : IOptionsSnapshot<RDFTripleStoreOptions>
        {
            public RDFTripleStoreOptions Value { get; } = new();

            public RDFTripleStoreOptions Get(string? name)
            {
                return Value;
            }
        }

        private sealed class ConsumedCapacity : IRDFTripleStoreConsumedCapacity
        {
            public void AddConsumedCapacity(RDFTripleStoreConsumedCapacity value)
            {
            }

            public RDFTripleStoreConsumedCapacity GetConsumedCapacity()
            {
                return RDFTripleStoreConsumedCapacity.None();
            }

            public void ResetConsumedCapacity()
            {
            }
        }

        /// <summary>
        /// Three callers at once, which run freely, of a store with numbered items. Each item has a new value whenever it is written.
        /// </summary>
        private sealed class Recording : IGraphSettingsService, IGraphSchemaService
        {
            public const int WritesBehind = 2;
            private const string Table = "t";

            private readonly Kind _kind;
            private readonly int _keyCount;
            private readonly Random _random;
            private readonly Lock _locker = new();
            private readonly AsyncLocal<int> _by = new();
            private readonly AmazonDynamoDBRDFTripleItemService _mapper = new();
            private readonly IRDFTripleStore? _store;
            private readonly AmazonDynamoDBRDFTripleIntegrityChecker? _checker;
            private readonly string? _directory;

            // What DynamoDB has, and has had. Of the other stores, only roughly what they have.
            private readonly int[] _table;
            private readonly List<int>[] _ever;
            private readonly int _busy;
            private int _lastValue;

            public Recording(int seed, Kind kind)
            {
#pragma warning disable CA5394 // Not used for security
                _random = new Random(seed);
                _kind = kind;
                _keyCount = GetKeyCount(kind);
                _table = new int[_keyCount + 1];
                _ever = [.. _table.Select(_ => new List<int> { Missing })];

                // In tenths. Some runs have a DynamoDB that is so busy that calls give up.
                _busy = (seed % 10) switch { 0 => 10, < 5 => 4, _ => 1 };
                var options = Options.Create(new GraphOptions { TableName = Table, GraphName = "g", PartitionCount = 1 });
                var client = Client.Create((request, _) => Task.FromResult(Handle(request)));
                IRDFTripleStore<StoreType.Data> data;
                switch (kind)
                {
                    case Kind.IntegrityChecker:
                        _checker = new AmazonDynamoDBRDFTripleIntegrityChecker(
                            this, new AmazonDynamoDBKeyService(new TableSchemaService(client)), client, _mapper, this);
                        return;
                    case Kind.DynamoDB:
                        data = new AmazonDynamoDBRDFTripleStore(
                            new StoreOptions(), client, _mapper, new ConsumedCapacity(), NullLogger<AmazonDynamoDBRDFTripleStore>.Instance);
                        break;
                    case Kind.FileBased:
                        _directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
                        data = new FileBasedRDFTripleStore(
                            options, Options.Create(new FileBasedRDFTripleStoreOptions { StoragePath = _directory }), new FileBasedRDFEventReader(options));
                        break;
                    case Kind.InMemory:
                    case Kind.InMemoryThatLags:
                    default:
                        data = new InMemoryRDFTripleStore(
                            options,
                            new InMemoryRDFEventReader(options),
                            Options.Create(new InMemoryRDFTripleStoreOptions { WritesBehind = kind == Kind.InMemoryThatLags ? WritesBehind : 0 }));
                        break;
                }

                // Without the cache, which StoreTraceTests records
                _store = new RDFTripleStore(new StoreOptions(), null!, data);
            }

            public List<string> Lines { get; } = [];

            private bool HasRequests => _kind is Kind.DynamoDB or Kind.IntegrityChecker;

            // More than one batch of keys has in DynamoDB
            public static int GetKeyCount(Kind kind)
            {
                return kind is Kind.DynamoDB or Kind.IntegrityChecker ? 110 : 6;
            }

            public async Task RunAsync()
            {
                try
                {
                    await Task.WhenAll(Enumerable.Range(1, 3).Select(by => Task.Run(async () =>
                    {
                        _by.Value = by;
                        for (var i = 0; i < (_checker != null ? 3 : HasRequests ? 5 : 12); i++)
                        {
                            await (_checker != null ? CheckerCallAsync(_checker) : StoreCallAsync(_store!, i == 0));
                        }
                    })));
                }
                finally
                {
                    if (_directory != null)
                    {
                        Directory.Delete(_directory, true);
                    }
                }
            }

            public GraphSettings GetGraphSettings()
            {
                return new(Table, "g", 1, "byPredicate", "byObject");
            }

            public Task<GraphSchema> GetGraphSchemaAsync(CancellationToken cancellationToken)
            {
                return Task.FromResult(new GraphSchema([], [], [], []));
            }

            private Task StoreCallAsync(IRDFTripleStore store, bool isFirst)
            {
                return Next(isFirst ? 1 : 10) switch
                {
                    < 3 => WriteAsync(store, isFirst),
                    3 => RemoveAsync(async (keys, token) => await store.WriteRDFTriplesAsync(
                        new WriteRDFTriplesRequest("token", true, [.. keys.Select(k => WriteRDFTriple.Create(new DeleteRDFTriple(Table, ToKey(k), VersionDetailCondition.None)))]), token), false),
                    < 6 => GetAsync(store),
                    _ => ReadPageAsync(store),
                };
            }

            private Task CheckerCallAsync(AmazonDynamoDBRDFTripleIntegrityChecker checker)
            {
                return Next(4) switch
                {
                    0 => ClearAsync(checker),
                    1 => CheckAsync(checker),
                    _ => RemoveAsync((keys, token) => checker.RemoveRdfTriplesAsync([.. keys.Select(k => ToItem(k, 1))], token), true),
                };
            }

            // An item that has a property but no node is reported, so all of them are
            private async Task CheckAsync(AmazonDynamoDBRDFTripleIntegrityChecker checker)
            {
                const int All = 1000000;
                Add("BeginPage", $"wanted |-> {ToSet(Enumerable.Range(1, _keyCount))}, start |-> 0, limit |-> {All}, most |-> 1000, forward |-> TRUE, consistent |-> TRUE");
                var report = await checker.CheckIntegrityAsync(CancellationToken.None);
                Add("Page", $"items |-> {ToPairs(report.RdfTriplesWithNoMatchingLiveInstance.Select(FromItem).OrderBy(i => i.Key))}, more |-> FALSE");
            }

            private async Task ClearAsync(AmazonDynamoDBRDFTripleIntegrityChecker checker)
            {
                Add("BeginClear");
                await EndAsync("Cleared", () => checker.ClearAllDataAsync(CancellationToken.None));
            }

            private async Task ReadPageAsync(IRDFTripleStore store)
            {
                var limit = 1 + Next(_keyCount > 10 ? 40 : 4);
                var forward = Next(2) == 0;
                var consistent = Next(2) == 0;
                var kind = Next(3);
                var digits = Next(3) switch { 0 => "0", 1 => "00", _ => string.Empty };
                var subject = Next(2);
                ImmutableList<int> wanted = [.. Enumerable.Range(1, _keyCount).Where(k => kind == 0
                    || (ToDigits(k).StartsWith(digits, StringComparison.Ordinal) && (kind == 1 || ToSubjectNumber(k) == subject)))];
                var start = Next(3) == 0 && wanted.Count > 0 ? wanted[Next(wanted.Count)] : 0;
                forward |= kind == 0;
                Add(
                    "BeginPage",
                    $"wanted |-> {ToSet(wanted)}, start |-> {start}, limit |-> {limit}, most |-> {limit + 1}, forward |-> {ToText(forward)}, "
                        + $"consistent |-> {ToText(IsConsistent(consistent && kind != 1))}");
                var startKey = start == 0 ? null : ToKey(start);
                ImmutableList<RDFTriple> items;
                bool hasNextPage;
                switch (kind)
                {
                    case 0:
                        var scanned = await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, startKey, limit, consistent, false), CancellationToken.None);
                        (items, hasNextPage) = (scanned.Items, scanned.HasNextPage);
                        break;
                    case 1:
                        var found = await store.QueryRDFTriplesByPartitionAndPredicateAsync(
                            new QueryRDFTriplesByPartitionAndPredicateRequest(
                                Table,
                                "p",
                                ToPredicatePrefix(digits),
                                startKey == null ? null : new RDFTripleKeyWithPartition(startKey.Subject, startKey.Predicate, "p"),
                                forward,
                                limit,
                                consistent,
                                false),
                            CancellationToken.None);
                        (items, hasNextPage) = (found.Items, found.HasNextPage);
                        break;
                    default:
                        var ofSubject = await store.QueryRDFTriplesAsync(
                            new QueryRDFTriplesRequest(Table, $"s{subject}", ToPredicatePrefix(digits), startKey, forward, limit, consistent, false), CancellationToken.None);
                        (items, hasNextPage) = (ofSubject.Items, ofSubject.HasNextPage);
                        break;
                }

                Add("Page", $"items |-> {ToPairs(items.Select(FromItem))}, more |-> {ToText(hasNextPage)}");
            }

            private async Task GetAsync(IRDFTripleStore store)
            {
                var consistent = Next(2) == 0;
                var keys = PickKeys(Next(4) == 0 ? _keyCount : 5);

                // Some twice
                var asked = keys.Concat(keys.Take(Next(3))).ToImmutableList();
                AddBatches("get", keys, 100, false, IsConsistent(consistent));
                await EndAsync("Got", async () =>
                {
                    var response = await store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [.. asked.Select(ToKey)], consistent), CancellationToken.None);
                    Assert.AreEqual(asked.Count, response.Items.Count);
                    return $"items |-> {ToPairs(asked.Select((k, i) => (k, Check(k, response.Items[i]))))}";
                });

                static int Check(int key, RDFTriple? item)
                {
                    Assert.IsTrue(item == null || FromItem(item).Key == key);
                    return item == null ? Missing : FromItem(item).Value;
                }
            }

            private async Task RemoveAsync(Func<ImmutableList<int>, CancellationToken, Task> removeAsync, bool inOrder)
            {
                var keys = PickKeys(Next(3) == 0 ? _keyCount : 5);
                AddBatches("remove", keys, 25, inOrder, true);
                await EndAsync("Removed", () => removeAsync(keys, CancellationToken.None));
            }

            private async Task WriteAsync(IRDFTripleStore store, bool isFirst)
            {
                var writes = PickKeys(isFirst ? Math.Min(_keyCount, 90) : 3).ConvertAll(key =>
                {
                    lock (_locker)
                    {
                        // Whatever it probably is, or else anything
                        var old = _random.Next(8) == 0 ? _random.Next(3) + Missing : _table[key];
                        old = old == Placeholder ? Missing : old;
                        var condition = old == Missing || _random.Next(3) == 0 ? VersionDetailCondition.None : new VersionDetailCondition(old, null);
                        var value = ++_lastValue;
                        var kind = old == Missing ? 0 : _random.Next(1, 5);
                        return (
                            Request: kind switch
                            {
                                0 => WriteRDFTriple.Create(new AddRDFTriple(Table, ToItem(key, value))),
                                1 => WriteRDFTriple.Create(new DeleteRDFTriple(Table, ToKey(key), condition)),
                                2 => WriteRDFTriple.Create(new CheckRDFTripleVersion(Table, ToKey(key), condition)),
                                _ => WriteRDFTriple.Create(new UpdateRDFTriple(Table, ToItem(key, value), condition)),
                            },
                            Key: key,
                            Old: old == Missing ? Missing : condition.NodeVersion ?? Any,
                            New: kind switch { 1 => Missing, 2 => Same, _ => value });
                    }
                });

                Add("BeginWrite", $"writes |-> {ToWrites(writes.Select(w => (w.Key, w.Old, w.New)))}");
                try
                {
                    await store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("token", false, [.. writes.Select(w => w.Request)]), CancellationToken.None);
                }
                catch (GraphlessDBConcurrencyException)
                {
                    Add("Refused");
                    return;
                }

                lock (_locker)
                {
                    if (!HasRequests)
                    {
                        writes.Where(w => w.New != Same).ToList().ForEach(w => _table[w.Key] = w.New);
                    }

                    Add("Wrote");
                }
            }

            private Task EndAsync(string kind, Func<Task> callAsync)
            {
                return EndAsync(kind, async () =>
                {
                    await callAsync();
                    return null;
                });
            }

            private async Task EndAsync(string kind, Func<Task<string?>> callAsync)
            {
                string? result;
                try
                {
                    result = await callAsync();
                }
                catch (GraphlessDBThroughputExceededException)
                {
                    Add("GaveUp");
                    return;
                }

                Add(kind, result);
            }

            private void AddBatches(string op, ImmutableList<int> keys, int size, bool inOrder, bool consistent)
            {
                Add("BeginBatches", $"op |-> \"{op}\", batches |-> <<{string.Join(", ", keys.Chunk(HasRequests ? size : _keyCount).Select(ToSet))}>>, "
                    + $"inOrder |-> {ToText(inOrder)}, consistent |-> {ToText(consistent)}");
            }

            // Whether a read can lag that asks for this
            private bool IsConsistent(bool asked)
            {
                return asked || _kind is Kind.InMemory or Kind.FileBased;
            }

            private object Handle(object request)
            {
                lock (_locker)
                {
                    // Most runs have fewer than 300. One that gets this far never ends.
                    Assert.IsTrue(Lines.Count < 3000, "The calls do not finish");

                    // Another process can write at any time, and lock items that do not exist. The checker makes none itself.
                    var others = _checker == null ? _random.Next(2) : _random.Next(3);
                    for (var i = 0; request is not DescribeTableRequest && i < others; i++)
                    {
                        var key = _random.Next(1, _keyCount + 1);
                        var value = _table[key] == Missing && _random.Next(4) == 0 ? Placeholder
                            : _table[key] != Missing && _random.Next(3) == 0 ? Missing
                            : ++_lastValue;
                        Set(key, value);
                        Lines.Add($"[by |-> 0, kind |-> \"Other\", key |-> {key}, value |-> {value}]");
                    }

                    return request switch
                    {
                        DescribeTableRequest => new DescribeTableResponse { Table = new TableDescription { KeySchema = [new("Subject", KeyType.HASH), new("Predicate", KeyType.RANGE)] } },
                        ScanRequest scan when _checker != null && scan.Limit == 25 => HandleClearingScan(scan),
                        ScanRequest scan => HandleScan(scan),
                        QueryRequest query => HandleQuery(query),
                        BatchGetItemRequest get => HandleGet(get),
                        BatchWriteItemRequest write => HandleRemove(write),
                        TransactWriteItemsRequest write => HandleWrite(write),
                        _ => throw new NotSupportedException(),
                    };
                }
            }

            private void Set(int key, int value)
            {
                _table[key] = value;
                _ever[key].Add(value);
            }

            private int Read(int key, bool consistent)
            {
                return consistent || _random.Next(4) > 0 ? _table[key] : _ever[key][_random.Next(_ever[key].Count)];
            }

            private ScanResponse HandleClearingScan(ScanRequest request)
            {
                Assert.AreEqual(Table, request.TableName);
                var keys = Enumerable.Range(1, _keyCount).Where(k => Read(k, request.ConsistentRead) != Missing).Take(request.Limit).ToList();
                Add("Scan", $"keys |-> {ToSet(keys)}, asked |-> {request.Limit}, consistent |-> {ToText(request.ConsistentRead)}");
                return new ScanResponse { Items = keys.ConvertAll(k => ToRow(k, _table[k] == Missing ? 1 : _table[k])) };
            }

            private ScanResponse HandleScan(ScanRequest request)
            {
                Assert.AreEqual(Table, request.TableName);
                var (items, last) = ReadRows(Enumerable.Range(1, _keyCount), request.ExclusiveStartKey, request.Limit, true, request.ConsistentRead, true);
                if (request.AttributesToGet.Count > 0)
                {
                    items = items.ConvertAll(row => row.Where(a => request.AttributesToGet.Contains(a.Key)).ToDictionary());
                }

                return new ScanResponse { Items = items, LastEvaluatedKey = last };
            }

            private QueryResponse HandleQuery(QueryRequest request)
            {
                Assert.AreEqual(Table, request.TableName);
                var values = request.ExpressionAttributeValues;
                var prefix = values.TryGetValue(":Predicate", out var predicate) ? predicate.S : string.Empty;
                var isIndex = !string.IsNullOrEmpty(request.IndexName);
                Assert.AreEqual(isIndex ? "tByPredicate" : null, request.IndexName);
                var keys = Enumerable.Range(1, _keyCount).Where(k => ToKey(k).Predicate.StartsWith(prefix, StringComparison.Ordinal)
                    && (isIndex ? values[":Partition"].S == "p" : ToKey(k).Subject == values[":Subject"].S));
                var (items, last) = ReadRows(keys, request.ExclusiveStartKey, request.Limit, request.ScanIndexForward, request.ConsistentRead, !isIndex);
                return new QueryResponse { Items = items, LastEvaluatedKey = last };
            }

            // DynamoDB can stop anywhere, and always says that there may be more if the limit is reached
            private (List<Dictionary<string, AttributeValue>> Items, Dictionary<string, AttributeValue> LastKey) ReadRows(
                IEnumerable<int> wanted, Dictionary<string, AttributeValue>? startKey, int limit, bool forward, bool consistent, bool hasPlaceholders)
            {
                var start = startKey is { Count: > 0 } ? FromKey(startKey) : 0;
                var rows = wanted
                    .Where(k => start == 0 || (forward ? k > start : k < start))
                    .Select(k => (Key: k, Value: Read(k, consistent)))
                    .Where(r => r.Value != Missing && (hasPlaceholders || r.Value != Placeholder))
                    .OrderBy(r => forward ? r.Key : -r.Key)
                    .ToList();
                var count = Math.Min(Math.Min(rows.Count, limit), _random.Next(2) == 0 ? limit : _random.Next(1, 30));
                var more = count > 0 && (count < rows.Count || count == limit || _random.Next(5) == 0);
                rows = rows.GetRange(0, count);
                Add("Read", $"wanted |-> {ToSet(wanted)}, start |-> {start}, asked |-> {limit}, forward |-> {ToText(forward)}, "
                    + $"consistent |-> {ToText(consistent)}, items |-> {ToPairs(rows)}, more |-> {ToText(more)}");
                return (rows.ConvertAll(r => ToRow(r.Key, r.Value)), more ? _mapper.ToAttributeMap(ToKey(rows[^1].Key)) : []);
            }

            private List<int> Process(List<int> keys)
            {
                return _random.Next(10) < _busy ? [.. keys.Where(_ => _random.Next(4) == 0).Take(keys.Count - 1)] : keys;
            }

            private BatchGetItemResponse HandleGet(BatchGetItemRequest request)
            {
                var asked = request.RequestItems.Single();
                Assert.AreEqual(Table, asked.Key);
                var keys = asked.Value.Keys.ConvertAll(FromKey);
                Assert.IsTrue(keys.Count is > 0 and <= 100 && keys.Distinct().Count() == keys.Count, "DynamoDB refuses these");
                var rows = Process(keys).ConvertAll(k => (Key: k, Value: Read(k, asked.Value.ConsistentRead)));
                Add("Ask", $"op |-> \"get\", keys |-> {ToSet(keys)}, done |-> {ToSet(rows.Select(r => r.Key))}, "
                    + $"consistent |-> {ToText(asked.Value.ConsistentRead)}, items |-> {ToPairs(rows)}");
                var rest = keys.Except(rows.Select(r => r.Key)).ToList();
                return new BatchGetItemResponse
                {
                    Responses = new() { [Table] = [.. rows.Where(r => r.Value != Missing).Select(r => ToRow(r.Key, r.Value))] },
                    UnprocessedKeys = rest.Count == 0 ? [] : new()
                    {
                        [Table] = new KeysAndAttributes { ConsistentRead = asked.Value.ConsistentRead, Keys = rest.ConvertAll(k => _mapper.ToAttributeMap(ToKey(k))) }
                    },
                };
            }

            private BatchWriteItemResponse HandleRemove(BatchWriteItemRequest request)
            {
                var asked = request.RequestItems.Single();
                Assert.AreEqual(Table, asked.Key);
                var keys = asked.Value.ConvertAll(w => FromKey(w.DeleteRequest.Key));
                Assert.IsTrue(keys.Count is > 0 and <= 25 && keys.Distinct().Count() == keys.Count, "DynamoDB refuses these");
                var done = Process(keys);
                done.ForEach(k => Set(k, Missing));
                Add("Ask", $"op |-> \"remove\", keys |-> {ToSet(keys)}, done |-> {ToSet(done)}, consistent |-> TRUE, items |-> <<>>");
                return new BatchWriteItemResponse
                {
                    UnprocessedItems = done.Count == keys.Count ? [] : new() { [Table] = asked.Value.Where(w => !done.Contains(FromKey(w.DeleteRequest.Key))).ToList() }
                };
            }

            private TransactWriteItemsResponse HandleWrite(TransactWriteItemsRequest request)
            {
                var writes = request.TransactItems.ConvertAll<(int Key, int Old, int New)>(item => item switch
                {
                    { Put: { } put } => (
                        FromKey(put.Item),
                        GetOld(put.TableName, put.ConditionExpression, put.ExpressionAttributeValues),
                        FromItem(_mapper.ToRDFTriple(put.Item)).Value),
                    { Delete: { } delete } => (FromKey(delete.Key), GetOld(delete.TableName, delete.ConditionExpression, delete.ExpressionAttributeValues), Missing),
                    { ConditionCheck: { } check } => (FromKey(check.Key), GetOld(check.TableName, check.ConditionExpression, check.ExpressionAttributeValues), Same),
                    _ => throw new NotSupportedException(),
                });
                var isHeld = writes.ConvertAll(w => w.Old == Any ? _table[w.Key] > 0 : _table[w.Key] == w.Old);
                var ok = isHeld.TrueForAll(h => h);
                if (ok)
                {
                    writes.Where(w => w.New != Same).ToList().ForEach(w => Set(w.Key, w.New));
                }

                Add("Commit", $"writes |-> {ToWrites(writes)}, ok |-> {ToText(ok)}");
                return ok ? new TransactWriteItemsResponse() : throw new TransactionCanceledException("Failed")
                {
                    CancellationReasons = isHeld.ConvertAll(h => new CancellationReason { Code = h ? "None" : "ConditionalCheckFailed" })
                };

                static int GetOld(string table, string condition, Dictionary<string, AttributeValue>? values)
                {
                    Assert.AreEqual(Table, table);
                    const string Exists = "attribute_exists(Subject)";
                    switch (condition)
                    {
                        case "attribute_not_exists(Subject)":
                            return Missing;
                        case Exists:
                            return Any;
                        default:
                            Assert.AreEqual($"{Exists} AND #VersionDetail.#NodeVersion = :NodeVersion", condition);
                            return int.Parse(values![":NodeVersion"].N, CultureInfo.InvariantCulture);
                    }
                }
            }

            private int Next(int count)
            {
                lock (_locker)
                {
                    return _random.Next(count);
                }
            }

            private ImmutableList<int> PickKeys(int most)
            {
                lock (_locker)
                {
                    return [.. Enumerable.Range(1, _keyCount).OrderBy(_ => _random.Next()).Take(1 + _random.Next(most))];
                }
            }
#pragma warning restore CA5394

            // Items are in the same order by subject and then predicate, and by predicate alone
            private static int ToSubjectNumber(int key)
            {
                return key <= 3 ? 0 : 1;
            }

            private static string ToDigits(int key)
            {
                return key.ToString("000", CultureInfo.InvariantCulture);
            }

            private static string ToPredicatePrefix(string digits)
            {
                var predicate = new HasProp("g", "T", "000", "v", "s").ToString();
                return predicate[..predicate.IndexOf("000", StringComparison.Ordinal)] + digits;
            }

            private static RDFTripleKey ToKey(int key)
            {
                var subject = $"s{ToSubjectNumber(key)}";
                return new RDFTripleKey(subject, new HasProp("g", "T", ToDigits(key), "v", subject).ToString());
            }

            private static RDFTriple ToItem(int key, int value)
            {
                var (subject, predicate) = (ToKey(key).Subject, ToKey(key).Predicate);
                return new RDFTriple(subject, predicate, " ", value.ToString(CultureInfo.InvariantCulture), "p", new VersionDetail(value, 0));
            }

            private static (int Key, int Value) FromItem(RDFTriple item)
            {
                var (key, value) = (HasProp.Parse(item.Predicate).PropertyName, int.Parse(item.Object, CultureInfo.InvariantCulture));
                var number = int.Parse(key, CultureInfo.InvariantCulture);

                // The checker does not ask for the version
                Assert.AreEqual(ToItem(number, value), item with { VersionDetail = item.VersionDetail ?? new VersionDetail(value, 0) });
                return (number, value);
            }

            private static int FromKey(Dictionary<string, AttributeValue> row)
            {
                var key = int.Parse(HasProp.Parse(row["Predicate"].S).PropertyName, CultureInfo.InvariantCulture);
                Assert.AreEqual(ToKey(key), new RDFTripleKey(row["Subject"].S, row["Predicate"].S));
                return key;
            }

            private Dictionary<string, AttributeValue> ToRow(int key, int value)
            {
                var row = value == Placeholder ? _mapper.ToAttributeMap(ToKey(key)) : _mapper.ToAttributeMap(ToItem(key, value));
                if (value == Placeholder)
                {
                    row.Add(ItemAttributeName.TRANSIENT.Value, new AttributeValue("1"));
                }

                return row;
            }

            private static string ToText(bool value)
            {
                return value ? "TRUE" : "FALSE";
            }

            private static string ToSet(IEnumerable<int> values)
            {
                return $"{{{string.Join(",", values)}}}";
            }

            private static string ToPairs(IEnumerable<(int Key, int Value)> items)
            {
                return $"<<{string.Join(",", items.Select(i => $"<<{i.Key},{i.Value}>>"))}>>";
            }

            private static string ToWrites(IEnumerable<(int Key, int Old, int New)> writes)
            {
                return $"{{{string.Join(",", writes.Select(w => $"<<{w.Key},{w.Old},{w.New}>>"))}}}";
            }

            private void Add(string kind, string? fields = null)
            {
                lock (_locker)
                {
                    Lines.Add($"[by |-> {_by.Value}, kind |-> \"{kind}\"{(fields == null ? string.Empty : ", ")}{fields}]");
                }
            }
        }

        /// <summary>
        /// Three callers at once that need the keys of two tables, of a DynamoDB that sometimes fails. Some give up.
        /// </summary>
        private sealed class KeyRecording : IDisposable
        {
            // The second is asked for by its ARN, but DynamoDB answers with its name
            public static readonly ImmutableList<(string Name, ImmutableList<string> Keys)> Tables =
                [("one", ["id"]), ("arn:aws:dynamodb:eu-west-1:000000000000:table/two", ["Predicate", "Subject"])];

            private readonly Random _random;
            private readonly Lock _locker = new();
            private readonly AsyncLocal<int> _by = new();
            private readonly TableSchemaService _schemas;
            private readonly AmazonDynamoDBKeyService _keys;

            public KeyRecording(int seed)
            {
#pragma warning disable CA5394 // Not used for security
                _random = new Random(seed);
                _schemas = new TableSchemaService(Client.Create(DescribeAsync));
                _keys = new AmazonDynamoDBKeyService(_schemas);
            }

            public List<string> Lines { get; } = [];

            public void Dispose()
            {
                _schemas.Dispose();
            }

            public async Task RunAsync()
            {
                await Task.WhenAll(Enumerable.Range(1, 3).Select(by => Task.Run(async () =>
                {
                    _by.Value = by;
                    for (var i = 0; i < 6; i++)
                    {
                        var table = Next(2);
                        using var cancellation = new CancellationTokenSource();
                        Add("Call", $"table |-> {table + 1}");
                        var call = CallAsync(table, cancellation.Token);
                        if (Next(4) == 0)
                        {
                            await cancellation.CancelAsync();
                        }

                        await call;
                    }
                })));
            }

            private async Task CallAsync(int table, CancellationToken cancellationToken)
            {
                var item = Tables.SelectMany(t => t.Keys).Append("other").ToImmutableDictionary(a => a, a => new AttributeValue($"value of {a}"));
                try
                {
                    var key = await _keys.CreateKeyMapAsync(Tables[table].Name, item, cancellationToken);
                    Assert.IsTrue(key.All(a => ReferenceEquals(a.Value, item[a.Key])));
                    Add("Return", $"keys |-> {{{Quote(key.Keys)}}}");
                }
                catch (Exception ex) when (ex is OperationCanceledException or InternalServerErrorException)
                {
                    Add("Failed");
                }
            }

            private async Task<object> DescribeAsync(object request, CancellationToken cancellationToken)
            {
                var name = ((DescribeTableRequest)request).TableName;
                var table = Tables.FindIndex(t => t.Name == name);
                Add("Ask", $"table |-> {table + 1}");
                await Task.Delay(Next(3), CancellationToken.None);
                if (Next(3) == 0 || cancellationToken.IsCancellationRequested)
                {
                    Add("Fail");
                    cancellationToken.ThrowIfCancellationRequested();
                    throw new InternalServerErrorException("Failed");
                }

                Add("Answer");
                return new DescribeTableResponse
                {
                    Table = new TableDescription { TableName = name.Split('/')[^1], KeySchema = [.. Tables[table].Keys.Select(k => new KeySchemaElement(k, KeyType.HASH))] }
                };
            }

            private int Next(int count)
            {
                lock (_locker)
                {
                    return _random.Next(count);
                }
            }
#pragma warning restore CA5394

            private void Add(string kind, string? fields = null)
            {
                lock (_locker)
                {
                    Lines.Add($"[by |-> {_by.Value}, kind |-> \"{kind}\"{(fields == null ? string.Empty : ", ")}{fields}]");
                }
            }
        }
    }
}
