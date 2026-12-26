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
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.FileBased;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Records what the cache and the event processors do, for TLC to check that ScopeCache.tla and Events.tla allow it.
    /// utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class StoreTraceTests
    {
        private const int RunCount = 80;

        public TestContext TestContext { get; set; } = null!;

        private static int FirstSeed => Environment.GetEnvironmentVariable("GRAPHLESSDB_TRACE_SEED") is { Length: > 0 } text
            ? int.Parse(text, CultureInfo.InvariantCulture)
            : 0;

        [TestMethod]
        public async Task CacheRunsAreRecorded()
        {
            // Each run has reads of an item, a subject and everything, and each of those is one run of the specification
            var runs = new List<List<string>>();
            for (var seed = FirstSeed; seed < FirstSeed + RunCount; seed++)
            {
                runs.AddRange(new CacheRecording(seed).Run());
            }

            await WriteAsync("TraceCache", "TraceScopeCache", runs, """
                  None = None  Threads = {1, 2, 3}  MaxValue = 1000  MaxCalls = 1000  Design = "Fixed"
                INVARIANTS NeverGoesBack
                """);
            AssertCovers(runs, "Other", "Hit", "Begin", "Read", "Return", "Write", "Finish");
            Assert.IsTrue(runs.SelectMany(r => r).Any(l => l.Contains("\"Return\"", StringComparison.Ordinal) && l.Contains("cached |-> None", StringComparison.Ordinal)),
                "Nothing else finished during a read");
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task EventRunsAreRecorded(bool isFileBased)
        {
            var runs = new List<List<string>>();
            for (var seed = FirstSeed; seed < FirstSeed + RunCount; seed++)
            {
                using var recording = new EventRecording(seed, isFileBased, TestContext.CancellationTokenSource.Token);
                runs.Add(await recording.RunAsync());
            }

            await WriteAsync(isFileBased ? "TraceFileEvents" : "TraceInMemoryEvents", "TraceEvents", runs, """
                  Processors = {1, 2, 3}  MaxEvents = 1000  MaxFailures = 1000  OneAtATime = TRUE
                INVARIANTS InOrder HandledWhenItReturns
                """);
            AssertCovers(runs, "Put", "Call", "Dequeue", "Handle", "Fail", "Return", "Cancelled");
        }

        private static void AssertCovers(List<List<string>> runs, params string[] kinds)
        {
            foreach (var kind in kinds)
            {
                Assert.IsTrue(runs.Any(run => run.Any(l => l.Contains($"kind |-> \"{kind}\"", StringComparison.Ordinal))), $"There was no {kind}");
            }
        }

        private static async Task WriteAsync(string name, string specification, List<List<string>> runs, string config)
        {
            if (Environment.GetEnvironmentVariable("GRAPHLESSDB_TRACE_DIRECTORY") is not { Length: > 0 } directory)
            {
                return;
            }

            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.tla"), $"""
                ---- MODULE {name} ----
                EXTENDS {specification}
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
        /// Several calls at once in a scope, on a store that lags. A call goes on when the scheduler lets it, and nothing else runs
        /// until it waits again, so what is recorded is the order in which things happened.
        /// </summary>
        private sealed class CacheRecording : IRDFTripleStore<StoreType.Data>
        {
            private const string Table = "t";
            private static readonly RDFTripleKey s_key = new("s", "a");
            private static readonly RDFTripleKey s_missingKey = new("s", "b");
            private static readonly GetRDFTriplesResponse s_noItems = new([], RDFTripleStoreConsumedCapacity.None());
            private static readonly QueryRDFTriplesRequest s_query = new(Table, "s", "", null, true, 5, false, false);
            private static readonly QueryRDFTriplesByPartitionAndPredicateRequest s_partitionQuery = new(Table, "p", "", null, true, 5, false, false);
            private static readonly ScanRDFTriplesRequest s_scan = new(Table, null, 5, false, false);

            private readonly Random _random;
            private readonly ConcurrentMemoryCache _cache = new();
            private readonly RDFTripleStore _store;
            private readonly List<string>[] _lines = [[], [], []];
            private readonly List<TaskCompletionSource> _waiting = [];
            private readonly AsyncLocal<Call?> _call = new();
            private int _value;

            public CacheRecording(int seed)
            {
#pragma warning disable CA5394 // Not used for security
                _random = new Random(seed);
                _store = new RDFTripleStore(new CacheOptions(), new CachedRDFTripleStore(this, _cache), null!);
            }

            public List<string>[] Run()
            {
                var calls = new Task[3];
                for (var step = 0; step < 60 || _waiting.Count > 0; step++)
                {
                    var thread = _random.Next(calls.Length);
                    if (step < 60 && _random.Next(6) == 0)
                    {
                        _value++;
                        AddToAll("Other", 0);
                    }
                    else if (step < 60 && (calls[thread]?.IsCompleted ?? true))
                    {
                        calls[thread] = CallAsync(thread + 1);
                    }
                    else if (_waiting.Count > 0)
                    {
                        var next = _waiting[_random.Next(_waiting.Count)];
                        _waiting.Remove(next);
                        next.SetResult();
                    }
                }

                foreach (var call in calls)
                {
                    Assert.IsTrue(call == null || call.IsCompletedSuccessfully, call?.Exception?.ToString() ?? "A call did not finish");
                }

                return _lines;
            }

            private Task CallAsync(int by)
            {
                var kind = _random.Next(6);
                if (kind >= 4)
                {
                    return WriteAsync(by, kind == 4);
                }

                var asked = _random.Next(4) switch { 0 => "consistent", 1 when kind > 0 => "fresh", _ => "any" };
                var call = new Call(by, kind, asked);
                var cached = kind < 3 ? GetCached(kind) : null;
                _call.Value = call;
                var task = ReadAsync(call, cached);
                _call.Value = null;
                if (!call.HasBegun && kind < 3)
                {
                    Add(call, "Hit", cached ?? -1);
                }

                return task;
            }

            private async Task ReadAsync(Call call, int? cached)
            {
                var consistent = call.Asked == "consistent";
                var fresh = call.Asked == "fresh";
                ImmutableList<RDFTriple?> items;
                switch (call.Kind)
                {
                    case 0:
                        // Sometimes with others
                        ImmutableList<RDFTripleKey> keys = _random.Next(3) switch { 0 => [s_key], 1 => [s_missingKey, s_key], _ => [s_key, s_missingKey, s_key] };
                        items = (await _store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, keys, consistent), CancellationToken.None)).Items;
                        Assert.AreEqual(keys.Count, items.Count);
                        items = [.. items.Where((_, i) => keys[i] == s_key)];
                        Assert.IsTrue(items.All(i => i == items[0]));
                        break;
                    case 1:
                        items = [.. (await _store.QueryRDFTriplesAsync(
                            s_query with { ConsistentRead = consistent, DisableInconsistentCacheRead = fresh }, CancellationToken.None)).Items];
                        break;
                    case 2:
                        items = [.. (await _store.ScanRDFTriplesAsync(
                            s_scan with { ConsistentRead = consistent, DisableInconsistentCacheRead = fresh }, CancellationToken.None)).Items];
                        break;
                    default:
                        // DynamoDB cannot read these consistently, so ScopeCache.tla does not describe them. They make no difference to the others.
                        await _store.QueryRDFTriplesByPartitionAndPredicateAsync(
                            s_partitionQuery with { ConsistentRead = consistent, DisableInconsistentCacheRead = fresh }, CancellationToken.None);
                        return;
                }

                var value = ToValue(items.FirstOrDefault());
                if (call.HasBegun)
                {
                    Add(call, "Return", value);
                }
                else
                {
                    Assert.AreEqual(cached, value);
                }
            }

            private async Task WriteAsync(int by, bool succeeds)
            {
                _call.Value = new Call(by, -1, succeeds ? "ok" : "lost");
                try
                {
                    await _store.WriteRDFTriplesAsync(
                        new WriteRDFTriplesRequest("token", false, [WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion(Table, s_key, VersionDetailCondition.None))]),
                        CancellationToken.None);
                    Assert.IsTrue(succeeds);
                }
                catch (GraphlessDBInternalServerErrorException) when (!succeeds)
                {
                }

                AddToAll("Finish", by);
            }

            private Task WaitAsync()
            {
                // The rest of the call then runs before SetResult returns
                var waiting = new TaskCompletionSource();
                _waiting.Add(waiting);
                return waiting.Task;
            }

            // Which of the versions so far the store returns
            private async Task<ImmutableList<RDFTriple>> ReadAsync(bool consistent)
            {
                var call = _call.Value!;
                call.HasBegun = true;
                Add(call, "Begin", -1, consistent);
                await WaitAsync();
                var value = consistent ? _value : _random.Next(_value + 1);
                Add(call, "Read", value);
                await WaitAsync();
                return value == 0 ? [] : [new RDFTriple(s_key.Subject, s_key.Predicate, " ", "o", "p", new VersionDetail(0, value))];
            }

            private static int ToValue(RDFTriple? item)
            {
                return item?.VersionDetail!.AllEdgesVersion ?? 0;
            }

            private int? GetCached(int kind)
            {
                return !_cache.TryGetValue(kind switch { 0 => s_key, 1 => s_query, _ => s_scan }, out var cached)
                    ? null
                    : cached switch
                    {
                        RDFTripleCacheEntry entry => ToValue(entry.Value),
                        QueryRDFTriplesResponse response => ToValue(response.Items.SingleOrDefault()),
                        ScanRDFTriplesResponse response => ToValue(response.Items.SingleOrDefault()),
                        _ => throw new NotSupportedException(),
                    };
            }

            private void AddToAll(string line, int by)
            {
                for (var kind = 0; kind < _lines.Length; kind++)
                {
                    Add(new Call(by, kind, "any"), line, -1);
                }
            }

            private void Add(Call call, string line, int value, bool consistent = false)
            {
                if (call.Kind < _lines.Length)
                {
                    _lines[call.Kind].Add($"[by |-> {call.By}, kind |-> \"{line}\", asked |-> \"{call.Asked}\", consistent |-> {(consistent ? "TRUE" : "FALSE")}, "
                        + $"value |-> {value}, current |-> {_value}, cached |-> {GetCached(call.Kind)?.ToString(CultureInfo.InvariantCulture) ?? "None"}]");
                }
            }

            async Task<GetRDFTriplesResponse> IRDFTripleKeyValueStore.GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                if (request.Keys.IsEmpty)
                {
                    return s_noItems;
                }

                if (!request.Keys.Contains(s_key))
                {
                    await WaitAsync();
                    return new GetRDFTriplesResponse([.. request.Keys.Select(_ => (RDFTriple?)null)], RDFTripleStoreConsumedCapacity.None());
                }

                var item = (await ReadAsync(request.ConsistentRead)).SingleOrDefault();
                return new GetRDFTriplesResponse([.. request.Keys.Select(k => k == s_key ? item : null)], RDFTripleStoreConsumedCapacity.None());
            }

            async Task<ScanRDFTriplesResponse> IRDFTripleStore.ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return new ScanRDFTriplesResponse(await ReadAsync(request.ConsistentRead), false, RDFTripleStoreConsumedCapacity.None());
            }

            async Task<QueryRDFTriplesResponse> IRDFTripleStore.QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return new QueryRDFTriplesResponse(await ReadAsync(request.ConsistentRead), false, RDFTripleStoreConsumedCapacity.None());
            }

            async Task<QueryRDFTriplesResponse> IRDFTripleStore.QueryRDFTriplesByPartitionAndPredicateAsync(
                QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
            {
                return new QueryRDFTriplesResponse(await ReadAsync(false), false, RDFTripleStoreConsumedCapacity.None());
            }

            async Task<WriteRDFTriplesResponse> IRDFTripleKeyValueStore.WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                var call = _call.Value!;
                await WaitAsync();
                var fails = call.Asked == "lost";

                // One that fails may have been made
                if (!fails || _random.Next(2) == 0)
                {
                    _value++;
                }

                AddToAll("Write", call.By);
                await WaitAsync();
                return fails
                    ? throw new GraphlessDBInternalServerErrorException("Lost")
                    : new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None());
            }

            Task IRDFTripleKeyValueStore.RunHouseKeepingAsync(CancellationToken cancellationToken)
            {
                throw new NotSupportedException();
            }

            private sealed class CacheOptions : IOptionsSnapshot<RDFTripleStoreOptions>
            {
                public RDFTripleStoreOptions Value { get; } = new() { ScopeCacheEnabled = true };

                public RDFTripleStoreOptions Get(string? name)
                {
                    return Value;
                }
            }

            // Kind is of an item, a subject, everything, or a partition
            private sealed record Call(int By, int Kind, string Asked)
            {
                public bool HasBegun { get; set; }
            }
        }

        private sealed record TestNode(string Id, VersionDetail Version) : INode(Id, Version, DateTime.UnixEpoch, DateTime.UnixEpoch, DateTime.MinValue);

#pragma warning disable CA1852 // DispatchProxy generates a subclass at run time
        private class NodeFactory : DispatchProxy
#pragma warning restore CA1852
        {
            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                Assert.AreEqual(nameof(IRDFTripleFactory.GetNode), targetMethod!.Name);
                var item = (RDFTriple)args![0]!;
                return new TestNode(item.Subject, item.VersionDetail!);
            }
        }

        /// <summary>
        /// Several calls at once to process the events of one node, while it is written and the handler sometimes fails. Event n is
        /// version n - 1. The stores, readers and processors are the real ones.
        /// </summary>
        private sealed class EventRecording : IInMemoryRDFEventReader, IFileBasedRDFEventReader, IGraphEventService, IGraphSettingsService, IDisposable
        {
            private const string Graph = "graph";
            private static readonly string s_typePredicate = new HasType(Graph, "Type", "s").ToString();

            private readonly Random _random;
            private readonly CancellationToken _cancellationToken;
            private readonly Lock _locker = new();
            private readonly List<Line> _lines = [];
            private readonly List<TaskCompletionSource<Outcome>> _waiting = [];
            private readonly AsyncLocal<int> _by = new();
            private readonly InMemoryRDFEventReader? _inMemoryReader;
            private readonly FileBasedRDFEventReader? _fileReader;
            private readonly IRDFTripleStore<StoreType.Data> _store;
            private readonly Func<CancellationToken, Task> _processAsync;
            private readonly string? _directory;
            private int _written;

            public EventRecording(int seed, bool isFileBased, CancellationToken cancellationToken)
            {
                _random = new Random(seed);
#pragma warning restore CA5394
                _cancellationToken = cancellationToken;
                var options = Options.Create(new GraphOptions { TableName = "t", GraphName = Graph, PartitionCount = 1 });
                var factory = DispatchProxy.Create<IRDFTripleFactory, NodeFactory>();
                if (isFileBased)
                {
                    _directory = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
                    _fileReader = new FileBasedRDFEventReader(options);
                    _store = new FileBasedRDFTripleStore(options, Options.Create(new FileBasedRDFTripleStoreOptions { StoragePath = _directory }), this);
                    var processor = new FileBasedNodeEventProcessor(this, this, this, factory, new PausingStore(_store) { AfterRead = WaitAndCheckAsync });
                    _processAsync = processor.ProcessFileBasedNodeEventsAsync;
                }
                else
                {
                    // The old node has to be read consistently
                    _inMemoryReader = new InMemoryRDFEventReader(options);
                    _store = new InMemoryRDFTripleStore(options, this, Options.Create(new InMemoryRDFTripleStoreOptions { WritesBehind = 2 }));
                    var processor = new InMemoryNodeEventProcessor(this, this, this, factory, new PausingStore(_store) { AfterRead = WaitAndCheckAsync });
                    _processAsync = processor.ProcessInMemoryNodeEventsAsync;
                }
            }

            private sealed record Line(int By, string Kind, int Event, string Batch);

            private enum Outcome
            {
                Succeed,
                Fail,
                WriteAndSucceed,
                CallAgainAndSucceed,
            }

            public OneAtATime Turns => _inMemoryReader?.Turns ?? _fileReader!.Turns;

            public async Task<List<string>> RunAsync()
            {
                var calls = new Task[3];
                var tokens = new CancellationTokenSource[3];
                for (var step = 0; step < 50 || calls.Any(c => c is { IsCompleted: false }); step++)
                {
                    _cancellationToken.ThrowIfCancellationRequested();
                    CheckLength();
                    var by = _random.Next(calls.Length);
                    var isEnding = step >= 50;
                    if (!isEnding && _random.Next(4) == 0)
                    {
                        await PutAsync();
                    }
                    else if (calls[by] is null or { IsCompleted: true })
                    {
                        if (!isEnding)
                        {
                            tokens[by] = new CancellationTokenSource();
                            calls[by] = CallAsync(by + 1, tokens[by].Token);
                        }
                    }
                    else if (!isEnding && _random.Next(12) == 0)
                    {
                        await tokens[by].CancelAsync();
                    }
                    else if (TakeNext() is { } next)
                    {
                        next.SetResult(isEnding ? Outcome.Succeed : _random.Next(9) switch
                        {
                            0 or 1 => Outcome.Fail,
                            2 => Outcome.WriteAndSucceed,
                            3 => Outcome.CallAgainAndSucceed,
                            _ => Outcome.Succeed,
                        });
                    }
                    else
                    {
                        await Task.Delay(1, _cancellationToken);
                    }
                }

                await Task.WhenAll(calls.Where(c => c != null));

                // Whatever failed is handled in the end
                var last = CallAsync(1, CancellationToken.None);
                while (!last.IsCompleted)
                {
                    CheckLength();
                    TakeNext()?.SetResult(Outcome.Succeed);
                    await Task.Yield();
                }

                await last;
                Assert.AreEqual(_written, _lines.Count(l => l.Kind == "Handle"));
                return [.. _lines.Select((l, i) => $"[by |-> {l.By}, kind |-> \"{l.Kind}\", event |-> {l.Event}, batch |-> <<{l.Batch}>>, leaving |-> {{{string.Join(", ", GetLeaving(i))}}}]")];
            }

            // Most runs have fewer than 100. One that gets this far never ends.
            private void CheckLength()
            {
                lock (_locker)
                {
                    Assert.IsTrue(_lines.Count < 2000, "The calls do not finish");
                }
            }

            // The calls whose next line says that they were cancelled
            private IEnumerable<int> GetLeaving(int index)
            {
                return Enumerable.Range(1, 3).Where(by => _lines.Skip(index).FirstOrDefault(l => l.By == by)?.Kind == "Cancelled");
            }

            public void Dispose()
            {
                _inMemoryReader?.Dispose();
                _fileReader?.Dispose();
                if (_directory != null)
                {
                    Directory.Delete(_directory, true);
                }
            }

            public GraphSettings GetGraphSettings()
            {
                return new GraphSettings("t", Graph, 1, "byPredicate", "byObject");
            }

            public async Task OnNodeEventAsync(NodeEvent nodeEvent, CancellationToken cancellationToken)
            {
                var version = nodeEvent.New!.Version.NodeVersion;
                Assert.AreEqual(version == 0 ? null : version - 1, nodeEvent.Old?.Version.NodeVersion);
                var outcome = await WaitAsync();
                if (outcome == Outcome.WriteAndSucceed)
                {
                    await PutAsync();
                }
                else if (outcome == Outcome.CallAgainAndSucceed)
                {
                    // It does nothing, as its turn could never come
                    var again = _processAsync(cancellationToken);
                    Assert.IsTrue(again.IsCompletedSuccessfully);
                }

                ThrowIfFailed(outcome);
                Add("Handle", version + 1, []);
            }

            void IInMemoryRDFEventReader.OnRDFTripleAdded(RDFTriple value)
            {
                OnWritten(value, _inMemoryReader!.OnRDFTripleAdded);
            }

            void IInMemoryRDFEventReader.OnRDFTripleUpdated(RDFTriple value)
            {
                OnWritten(value, _inMemoryReader!.OnRDFTripleUpdated);
            }

            ImmutableList<RDFTriple> IInMemoryRDFEventReader.DequeueRDFTripleEvents()
            {
                return Dequeue(_inMemoryReader!.DequeueRDFTripleEvents);
            }

            void IInMemoryRDFEventReader.ReturnRDFTripleEvents(ImmutableList<RDFTriple> values)
            {
                Return(values, _inMemoryReader!.ReturnRDFTripleEvents);
            }

            void IFileBasedRDFEventReader.OnRDFTripleAdded(RDFTriple rdfTriple)
            {
                OnWritten(rdfTriple, _fileReader!.OnRDFTripleAdded);
            }

            void IFileBasedRDFEventReader.OnRDFTripleUpdated(RDFTriple rdfTriple)
            {
                OnWritten(rdfTriple, _fileReader!.OnRDFTripleUpdated);
            }

            ImmutableList<RDFTriple> IFileBasedRDFEventReader.DequeueRDFTripleEvents()
            {
                return Dequeue(_fileReader!.DequeueRDFTripleEvents);
            }

            void IFileBasedRDFEventReader.ReturnRDFTripleEvents(ImmutableList<RDFTriple> values)
            {
                Return(values, _fileReader!.ReturnRDFTripleEvents);
            }

            private static void ThrowIfFailed(Outcome outcome)
            {
                if (outcome == Outcome.Fail)
                {
                    throw new GraphlessDBInternalServerErrorException("Failed");
                }
            }

            private async Task CallAsync(int by, CancellationToken cancellationToken)
            {
                _by.Value = by;
                Add("Call", 0, []);
                try
                {
                    await _processAsync(cancellationToken);
                    Add("Return", 0, []);
                }
                catch (GraphlessDBInternalServerErrorException)
                {
                    // Recorded when the events were put back
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    Add("Cancelled", 0, []);
                }
            }

            // A node is written with the row of its version, which is not an event
            private async Task PutAsync()
            {
                var version = new VersionDetail(Interlocked.Increment(ref _written) - 1, 0);
                var type = new RDFTriple("s", s_typePredicate, " ", "o", "0", version);
                var blob = new RDFTriple("s", new HasBlob(Graph, "Type", version.NodeVersion).ToString(), " ", "o", "0", null);
                await _store.WriteRDFTriplesAsync(
                    new WriteRDFTriplesRequest(
                        Guid.NewGuid().ToString(),
                        false,
                        [
                            WriteRDFTriple.Create(new AddRDFTriple("t", blob)),
                            version.NodeVersion == 0
                                ? WriteRDFTriple.Create(new AddRDFTriple("t", type))
                                : WriteRDFTriple.Create(new UpdateRDFTriple("t", type, VersionDetailCondition.None)),
                        ]),
                    CancellationToken.None);
            }

            private TaskCompletionSource<Outcome>? TakeNext()
            {
                lock (_locker)
                {
                    var next = _waiting.FirstOrDefault();
                    _waiting.Remove(next!);
                    return next;
                }
            }

            private Task<Outcome> WaitAsync()
            {
                lock (_locker)
                {
                    var waiting = new TaskCompletionSource<Outcome>();
                    _waiting.Add(waiting);
                    return waiting.Task;
                }
            }

            private async Task WaitAndCheckAsync()
            {
                ThrowIfFailed(await WaitAsync());
            }

            // Each is recorded at the same time as it is done
            private void OnWritten(RDFTriple value, Action<RDFTriple> inner)
            {
                lock (_locker)
                {
                    inner(value);
                    if (value.Predicate == s_typePredicate)
                    {
                        Add("Put", value.VersionDetail!.NodeVersion + 1, []);
                    }
                }
            }

            private ImmutableList<RDFTriple> Dequeue(Func<ImmutableList<RDFTriple>> inner)
            {
                lock (_locker)
                {
                    var values = inner();
                    Add("Dequeue", 0, values);
                    return values;
                }
            }

            private void Return(ImmutableList<RDFTriple> values, Action<ImmutableList<RDFTriple>> inner)
            {
                lock (_locker)
                {
                    inner(values);
                    Add("Fail", 0, values);
                }
            }

            private void Add(string kind, int written, ImmutableList<RDFTriple> batch)
            {
                lock (_locker)
                {
                    _lines.Add(new Line(_by.Value, kind, written, string.Join(", ", batch.Select(b => b.VersionDetail == null ? 0 : b.VersionDetail.NodeVersion + 1))));
                }
            }
        }
    }
}
