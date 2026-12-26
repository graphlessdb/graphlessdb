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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Records what the graph asks its store for, for TLC to check that GraphCalls.tla allows it.
    /// utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class GraphCallTraceTests
    {
        private const int RunCount = 80;
        private const string Graph = "g";
        private const string Table = "t";
        private const int Partitions = 2;
        private const string Username = nameof(User.Username);
        private static readonly string s_longName = new('c', 100);

        [TestMethod]
        [Timeout(120000)]
        public async Task GraphRunsAreRecorded()
        {
            var recordings = Enumerable.Range(StoreCallTraceTests.FirstSeed, RunCount).Select(seed => new Recording(seed)).ToList();
            await Task.WhenAll(recordings.Select(r => r.RunAsync()));

            // Rows and contents have the same numbers in every run
            var names = new Names(recordings);
            var runs = recordings.ConvertAll(r => r.Lines.ConvertAll(line => line(names)));
            await StoreCallTraceTests.WriteAsync("TraceGraph", "TraceGraphCalls", runs, """
                  Keys <- RecordedKeys  Rank <- RecordedRank  Owner <- RecordedOwner  RowsOf <- RecordedRows
                  Callers = {0, 1, 2, 3}  MaxCalls = 100000  HasLag = TRUE  Most = 1000  Design = "Fixed"
                INVARIANTS RowsAreInOrder GetsAreRight
                """, names.Definitions);
            StoreCallTraceTests.AssertCovers(
                runs, "Other", "BeginPut", "BeginPage", "BeginGet", "BeginClear", "Read", "Query", "Write", "Wrote", "Failed", "Page", "Got", "NotFound", "Cleared");
        }

        /// <summary>
        /// Numbers for rows, in the order of their predicates, and for what they contain.
        /// </summary>
        private sealed class Names
        {
            private readonly ImmutableDictionary<RDFTripleKey, int> _keys;
            private readonly ImmutableDictionary<string, int> _contents;
            private readonly ImmutableDictionary<string, int> _ranks;
            private readonly ImmutableDictionary<string, ImmutableList<RDFTripleKey>> _rowsOf;

            public Names(IReadOnlyCollection<Recording> recordings)
            {
                _keys = recordings.SelectMany(r => r.Keys).Distinct()
                    .OrderBy(k => k.Predicate, StringComparer.Ordinal).ThenBy(k => k.Subject, StringComparer.Ordinal)
                    .Select((key, i) => (key, i)).ToImmutableDictionary(e => e.key, e => e.i + 1);
                _contents = recordings.SelectMany(r => r.Contents).Distinct().Select((text, i) => (text, i)).ToImmutableDictionary(e => e.text, e => e.i + 1);
                _ranks = _keys.Keys.Select(k => GetRankText(k.Predicate)).Concat(recordings.SelectMany(r => r.Prefixes).Select(GetRankText)).Distinct()
                    .Order(StringComparer.Ordinal).Select((text, i) => (text, i)).ToImmutableDictionary(e => e.text, e => e.i + 1);
                _rowsOf = recordings.SelectMany(r => r.RowsOf).DistinctBy(e => e.Key).ToImmutableDictionary(e => e.Key, e => e.Value);
            }

            public string Definitions => $"""
                RecordedKeys == 1..{_keys.Count}
                RecordedRank == TLCEval(<<{string.Join(", ", _keys.OrderBy(k => k.Value).Select(k => _ranks[GetRankText(k.Key.Predicate)]))}>>)
                RecordedOwner == TLCEval(<<{string.Join(", ", _keys.OrderBy(k => k.Value).Select(k => ToNumber(new RDFTripleKey(k.Key.Subject, new HasType(Graph, nameof(User), k.Key.Subject).ToString()))))}>>)
                RecordedRows == TLCEval(<<{string.Join(", ", _contents.OrderBy(c => c.Value).Select(c => ToSet(_rowsOf.GetValueOrDefault(c.Key, []))))}>>)
                """;

            // What comes after the prefix of a query for edges is the same in both directions
            private static string GetRankText(string predicate)
            {
                var parts = predicate.Split('#');
                return parts.Length > 3 && parts[1] is HasInEdge.Name or HasOutEdge.Name or HasInEdgeProp.Name or HasOutEdgeProp.Name
                    ? string.Join('#', parts[3..])
                    : predicate;
            }

            public int ToNumber(RDFTripleKey? key)
            {
                return key == null ? 0 : _keys[key];
            }

            public int ToRank(string predicate)
            {
                return _ranks[GetRankText(predicate)];
            }

            public string ToSet(IEnumerable<RDFTripleKey> keys)
            {
                return $"{{{string.Join(",", keys.Select(ToNumber))}}}";
            }

            public string ToSequence(IEnumerable<RDFTripleKey> keys)
            {
                return $"<<{string.Join(",", keys.Select(ToNumber))}>>";
            }

            public string ToSet(Func<RDFTripleKey, bool> isWanted)
            {
                return ToSet(_keys.Keys.Where(isWanted));
            }

            public string ToFits(Func<string, bool> isMatch)
            {
                return $"{{{string.Join(",", _contents.Where(c => c.Key.StartsWith('=', StringComparison.Ordinal) && isMatch(c.Key[1..])).Select(c => c.Value))}}}";
            }

            public int ToContent(string? content)
            {
                return content == null ? 0 : _contents[content];
            }

            // The content, and the two numbers of the version
            public string ToRow(Contents? row)
            {
                return row == null ? "<<0,0,0>>" : $"<<{ToContent(row.Text)},{row.Version?.NodeVersion ?? -1},{row.Version?.AllEdgesVersion ?? -1}>>";
            }

            public string ToPairs(IEnumerable<(RDFTripleKey Key, Contents Row)> rows)
            {
                return $"<<{ToItems(rows)}>>";
            }

            public string ToPairSet(IEnumerable<(RDFTripleKey Key, Contents Row)> rows)
            {
                return $"{{{ToItems(rows)}}}";
            }

            private string ToItems(IEnumerable<(RDFTripleKey Key, Contents Row)> rows)
            {
                return string.Join(",", rows.Select(r => $"<<{ToNumber(r.Key)},{ToRow(r.Row)}>>"));
            }
        }

        private sealed record Contents(string Text, VersionDetail? Version);

        /// <summary>
        /// Three callers at once, which run freely, of a graph with a few users who like each other.
        /// </summary>
        private sealed class Recording
        {
            private static readonly DateTime s_start = new(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            private static readonly CancellationToken s_token = CancellationToken.None;

            private readonly Random _random;
            private readonly Lock _locker = new();
            private readonly AsyncLocal<int> _by = new();
            private readonly ServiceProvider _services;
            private readonly IServiceScope _scope;
            private readonly IGraphQueryService _graph;
            private readonly IRDFTripleFactory _factory;
            private readonly IGraphPartitionService _partitions;
            private readonly IGraphCursorSerializationService _cursors;

            // What each row has been. The last is what it is.
            private readonly Dictionary<RDFTripleKey, List<RDFTriple?>> _rows = [];
            private readonly HashSet<string> _usedIds = [];
            private int _time;

            public Recording(int seed)
            {
#pragma warning disable CA5394 // Not used for security
                _random = new Random(seed);
                _services = new ServiceCollection()
                    .AddLogging()
                    .AddGraphEntityTypeNativeServiceOptions(o =>
                    {
                        o.TypeMappings.Add(nameof(User), typeof(User));
                        o.TypeMappings.Add(nameof(UserLikesUserEdge), typeof(UserLikesUserEdge));
                    })
                    .AddGraphlessDBEntitySerializerOptions(o => o.JsonContext = GraphlessDBTestContext.Default)
                    .AddGraphlessDBDomainGraph()
                    .AddSingleton<IGraphSettingsService, Settings>()
                    .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                    .AddSingleton<IRDFTripleStore>(new Store(this))
                    .BuildServiceProvider();
                _scope = _services.CreateScope();
                _graph = _scope.ServiceProvider.GetRequiredService<IGraphQueryService>();
                _factory = _scope.ServiceProvider.GetRequiredService<IRDFTripleFactory>();
                _partitions = _scope.ServiceProvider.GetRequiredService<IGraphPartitionService>();
                _cursors = _scope.ServiceProvider.GetRequiredService<IGraphCursorSerializationService>();
            }

            public List<Func<Names, string>> Lines { get; } = [];

            public HashSet<RDFTripleKey> Keys { get; } = [];

            public HashSet<string> Contents { get; } = [];

            public HashSet<string> Prefixes { get; } = [];

            // The rows that a user with each content has for its properties
            public Dictionary<string, ImmutableList<RDFTripleKey>> RowsOf { get; } = [];

            public async Task RunAsync()
            {
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await Task.WhenAll(Enumerable.Range(1, 3).Select(by => Task.Run(async () =>
                {
                    _by.Value = by;
                    if (by == 1)
                    {
                        // The others start with some of the users there
                        await PutAsync(true);
                        started.SetResult();
                    }

                    await started.Task;
                    for (var i = 0; i < 9; i++)
                    {
                        await (Next(24) switch
                        {
                            0 => ClearAsync(),
                            < 11 => PutAsync(false),
                            < 14 => GetAsync(),
                            < 18 => PageOfNodesAsync(),
                            _ => PageOfEdgesAsync(),
                        });
                    }
                })));
                _scope.Dispose();
                await _services.DisposeAsync();
            }

            private async Task ClearAsync()
            {
                Add("BeginClear", n => $"partitions |-> <<{string.Join(", ", GetPartitions().Select(p => n.ToSet(IsWanted(p, $"{Graph}#"))))}>>");
                await _graph.ClearAsync(s_token);
                Add("Cleared");
            }

            // Nodes or edges by their keys, some of which are there and some not
            private async Task GetAsync()
            {
                var (kind, consistent, must) = (Next(3), Next(2) == 0, Next(2) == 0);
                var isOne = Next(2) == 0;
                var ids = Enumerable.Range(0, isOne ? 1 : Next(4)).Select(_ => PickId()).Distinct().ToImmutableList();
                var versions = ids.ConvertAll(id => new VersionedNodeKey(id, Next(3)));
                var edges = ids.ConvertAll(id => new EdgeKey(nameof(UserLikesUserEdge), id, PickId()));
                consistent &= !(kind == 1 && isOne && !must);
                var keys = kind switch
                {
                    0 => ids.ConvertAll(ToNodeKey),
                    1 => versions.ConvertAll(v => new RDFTripleKey(v.Id, new HasBlob(Graph, nameof(User), v.Version).ToString())),
                    _ => edges.ConvertAll(e => new RDFTripleKey(e.InId, ToPredicate(true, e))),
                };
                Know(keys);
                Add("BeginGet", n => $"keys |-> {n.ToSequence(keys)}, must |-> {ToText(must)}, consistent |-> {ToText(consistent)}");
                try
                {
                    ImmutableList<IEntity?> found = (kind, must, isOne) switch
                    {
                        (0, false, false) => [.. (await _graph.TryGetNodesAsync(new TryGetNodesRequest(ids, consistent), s_token)).Nodes.Select(e => e?.Node)],
                        (0, true, false) => [.. (await _graph.GetNodesAsync(new GetNodesRequest(ids, consistent), s_token)).Nodes.Select(e => e.Node)],
                        (0, false, true) => [(await _graph.TryGetNodeAsync(ids[0], consistent, s_token))?.Node],
                        (0, true, true) => [(await _graph.GetNodeAsync(ids[0], consistent, s_token)).Node],
                        (1, false, false) => [.. (await _graph.TryGetVersionedNodesAsync(new TryGetVersionedNodesRequest(versions, consistent), s_token)).Nodes.Select(e => e?.Node)],
                        (1, true, false) => [.. (await _graph.GetVersionedNodesAsync(new GetVersionedNodesRequest(versions, consistent), s_token)).Nodes.Select(e => e.Node)],
                        (1, false, true) => [(await _graph.TryGetVersionedNodeAsync(versions[0], s_token))?.Node],
                        (1, true, true) => [(await _graph.GetVersionedNodeAsync(versions[0], consistent, s_token)).Node],
                        (_, false, false) => [.. (await _graph.TryGetEdgesAsync(new TryGetEdgesRequest(edges, consistent), s_token)).Edges.Select(e => e?.Node)],
                        (_, true, false) => [.. (await _graph.GetEdgesAsync(new GetEdgesRequest(edges, consistent), s_token)).Edges.Select(e => e.Node)],
                        (_, false, true) => [(await _graph.TryGetEdgeAsync(edges[0], consistent, s_token))?.Node],
                        (_, true, true) => [(await _graph.GetEdgeAsync(edges[0], consistent, s_token)).Node],
                    };
                    Add("Got", n => $"contents |-> <<{string.Join(",", found.Select(e => n.ToContent(e == null ? null : ToContents(e).Text)))}>>");
                }
                catch (Exception ex) when (ex is NodesNotFoundException or EdgesNotFoundException)
                {
                    Add("NotFound");
                }
            }

            private async Task PageOfNodesAsync()
            {
                var (consistent, descending, first, limit) = (Next(2) == 0, Next(2) == 0, Next(2) == 0, 1 + Next(4));
                var (kind, isEquals) = (Next(4), Next(2) == 0);
                var filters = Enumerable.Range(0, kind == 3 ? 2 : 1).Select(_ => PickFilter(isEquals)).ToImmutableList();
                var forward = first != (descending && kind != 0);
                var prefix = kind == 0 ? $"{Graph}#{HasType.Name}#{nameof(User)}#" : $"{Graph}#{HasProp.Name}#{nameof(User)}#{Username}#";
                var all = kind < 2 ? Enumerable.Repeat(new Filter(string.Empty, null), 1) : filters.Select(f => f.Filter);
                var queries = GetPartitions().SelectMany(p => all.Select(f => new Query(IsWanted(p, prefix + f.KeyPrefix), null, prefix, f))).ToImmutableList();
                await PagesAsync(kind > 0 ? "value" : consistent ? "type" : "copies", _ => [queries], forward, limit, consistent, async cursor =>
                {
                    var page = first ? ConnectionArguments.GetFirst(limit, cursor) : ConnectionArguments.GetLast(limit, cursor);
                    var response = kind switch
                    {
                        0 => await _graph.GetConnectionByTypeAsync(new(nameof(User), page, consistent), s_token),
                        1 => await _graph.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, descending, page, consistent), s_token),
                        2 => await _graph.GetConnectionByTypePropertyNameAndValueAsync(
                            new(nameof(User), Username, filters[0].Operator, filters[0].Value, descending, page, consistent), s_token),
                        _ => await _graph.GetConnectionByTypePropertyNameAndValuesAsync(
                            new(nameof(User), Username, filters[0].Operator, [.. filters.Select(f => f.Value)], descending, page, consistent), s_token),
                    };
                    return ([.. response.Connection.Edges.Select(e => (FromCursor(e.Cursor), (Contents?)ToContents(e.Node)))], response.Connection.PageInfo);
                }, first);
            }

            // The edges of some users, in either direction or both
            private async Task PageOfEdgesAsync()
            {
                var (consistent, descending, first, limit) = (Next(2) == 0, Next(2) == 0, Next(2) == 0, 1 + Next(4));
                var (direction, kind) = (Next(3), Next(4));
                kind = direction == 2 && kind == 0 ? 1 : kind;
                var ids = Enumerable.Range(0, 1 + Next(3)).Select(_ => PickId()).Distinct().ToImmutableList();
                var (propertyOperator, value, filter) = PickFilter(Next(2) == 0);
                filter = kind == 3 ? filter : new Filter(string.Empty, null);
                var forward = first != (descending && kind == 2);
                const string Property = nameof(UserLikesUserEdge.LikedByUsername);
                var rest = $"#{nameof(User)}#{(kind == 0 ? string.Empty : $"{nameof(UserLikesUserEdge)}#")}{(kind > 1 ? $"{Property}#" : string.Empty)}";
                string[] names = (direction, kind > 1) switch
                {
                    (0, false) => [HasInEdge.Name],
                    (1, false) => [HasOutEdge.Name],
                    (_, false) => [HasInEdge.Name, HasOutEdge.Name],
                    (0, true) => [HasInEdgeProp.Name],
                    (1, true) => [HasOutEdgeProp.Name],
                    _ => [HasInEdgeProp.Name, HasOutEdgeProp.Name],
                };
                var nodes = new Connection<RelayEdge<INode>, INode>(
                    [.. ids.Select(id => new RelayEdge<INode>(
                        _cursors.Serialize(Cursor.Create(CursorNode.Empty with { HasType = new HasTypeCursor(id, "0", []) })), ToUser(id, "x")))],
                    PageInfo.Empty);
                await PagesAsync(
                    "edges",
                    cursor => [.. ids.Skip(cursor == null ? 0 : ids.IndexOf(cursor.Subject)).Select(id => names
                        .Select(name => $"{Graph}#{name}{rest}")
                        .Select(prefix => new Query(k => k.Subject == id && k.Predicate.StartsWith(prefix + filter.KeyPrefix, StringComparison.Ordinal), id, prefix, filter))
                        .ToImmutableList())],
                    forward,
                    limit,
                    consistent,
                    async cursor =>
                    {
                        var request = new ToEdgeQueryRequest(
                            nameof(User),
                            kind == 0 ? null : nameof(UserLikesUserEdge),
                            nodes,
                            kind == 2 ? new OrderArguments(Property, descending ? OrderDirection.Desc : OrderDirection.Asc) : null,
                            kind == 3 ? new EdgeFilterArguments(Property, propertyOperator, value) : null,
                            first ? ConnectionArguments.GetFirst(limit, cursor) : ConnectionArguments.GetLast(limit, cursor),
                            consistent);
                        var response = await (direction switch
                        {
                            0 => _graph.GetInToEdgeConnectionAsync(request, s_token),
                            1 => _graph.GetOutToEdgeConnectionAsync(request, s_token),
                            _ => _graph.GetInAndOutToEdgeConnectionAsync(request, s_token),
                        });
                        foreach (var edge in response.Connection.Edges)
                        {
                            StringAssert.EndsWith(FromCursor(edge.Cursor).Predicate, $"#{edge.Node.InId}#{edge.Node.OutId}", StringComparison.Ordinal);
                            Assert.AreEqual(nameof(UserLikesUserEdge), edge.Node.TypeName);
                        }

                        return ([.. response.Connection.Edges.Select(e => (FromCursor(e.Cursor), (Contents?)null))], response.Connection.PageInfo);
                    },
                    first);
            }

            // Some pages, each after the last
            private async Task PagesAsync(
                string mode,
                Func<RDFTripleKey?, ImmutableList<ImmutableList<Query>>> getGroups,
                bool forward,
                int limit,
                bool consistent,
                Func<string?, Task<(ImmutableList<(RDFTripleKey Key, Contents? Row)> Items, PageInfo PageInfo)>> readAsync,
                bool first)
            {
                string? cursor = null;
                do
                {
                    var start = cursor == null ? null : FromCursor(cursor);
                    var groups = getGroups(start);
                    foreach (var query in groups.SelectMany(g => g))
                    {
                        lock (_locker)
                        {
                            Prefixes.Add(query.Prefix + query.Filter.KeyPrefix);
                        }

                        // Where the query starts, which might not have a row
                        if (start != null)
                        {
                            Know([new RDFTripleKey(query.Subject ?? start.Subject, query.Prefix + GetRest(start.Predicate, query.Prefix))]);
                        }
                    }

                    Add("BeginPage", n => $"mode |-> \"{mode}\", groups |-> <<{string.Join(", ", groups.Select(g => $"<<{string.Join(", ", g.Select(q => ToQuery(n, q)))}>>"))}>>, "
                        + $"cursor |-> {(start == null ? 0 : n.ToRank(start.Predicate))}, forward |-> {ToText(forward)}, limit |-> {limit}, consistent |-> {ToText(consistent)}");
                    var (items, info) = await readAsync(cursor);
                    Assert.IsFalse(first ? info.HasPreviousPage : info.HasNextPage);
                    var isEmpty = info.EndCursor.Length == 0;
                    Assert.AreEqual(isEmpty, info.StartCursor.Length == 0);
                    var more = info.HasNextPage || info.HasPreviousPage;
                    Add("Page", n => $"items |-> {(mode == "edges" ? n.ToSequence(items.Select(i => i.Key)) : n.ToPairs(items.Select(i => (i.Key, i.Row!))))}, more |-> {ToText(more)}, "
                        + $"first |-> {n.ToNumber(isEmpty ? null : FromCursor(info.StartCursor))}, last |-> {n.ToNumber(isEmpty ? null : FromCursor(info.EndCursor))}");
                    cursor = isEmpty ? null : info.EndCursor;
                }
                while (cursor != null && Next(3) > 0);
            }

            private static string ToQuery(Names names, Query query)
            {
                var start = query.Prefix + query.Filter.KeyPrefix;
                return $"[wanted |-> {names.ToSet(query.IsWanted)}, low |-> {names.ToRank(start)}, "
                    + $"starts |-> {names.ToSet(k => k.Predicate.StartsWith(start, StringComparison.Ordinal) && (query.Subject == null || k.Subject == query.Subject))}, "
                    + $"filtered |-> {ToText(query.Filter.IsMatch != null)}, fits |-> {(query.Filter.IsMatch == null ? "{}" : names.ToFits(query.Filter.IsMatch))}]";
            }

            // What follows as many parts as the prefix has
            private static string GetRest(string predicate, string prefix)
            {
                return string.Join('#', predicate.Split('#')[(prefix.Split('#').Length - 1)..]);
            }

            // Only the first 100 characters of a value are in a key
            private (PropertyOperator Operator, string Value, Filter Filter) PickFilter(bool isEquals)
            {
                var value = PickName();
                var keyText = value[..Math.Min(100, value.Length)];
                return isEquals
                    ? (PropertyOperator.Equals, value, new Filter($"{keyText}#", stored => stored == value))
                    : (PropertyOperator.StartsWith, value, new Filter(keyText, value.Length > 100 ? stored => stored.StartsWith(value, StringComparison.Ordinal) : null));
            }

            private async Task PutAsync(bool isFirst)
            {
                var nodes = new Dictionary<string, INode>();
                var checks = new Dictionary<string, INode>();
                var edges = new Dictionary<EdgeKey, IEdge>();
                lock (_locker)
                {
                    foreach (var id in isFirst ? Enumerable.Range(0, 3).Select(i => GlobalId.Get<User>($"{i}")) : Enumerable.Range(0, Next(3)).Select(_ => PickId()))
                    {
                        if (_usedIds.Add(id))
                        {
                            nodes[id] = ToUser(id, PickName());
                        }
                        else if (PickUser(id) is { } user)
                        {
                            var version = new VersionDetail(user.Version.NodeVersion + 1, user.Version.AllEdgesVersion);
                            nodes[id] = Next(4) == 0
                                ? user with { Version = version, DeletedAt = GetTime() }
                                : user with { Version = version, UpdatedAt = GetTime(), Username = PickName() };
                        }
                    }

                    // Mostly between users who are there or are put
                    var ids = _rows.Where(r => HasType.IsPredicate(r.Key.Predicate) && r.Value[^1] != null).Select(r => r.Key.Subject)
                        .Concat(nodes.Keys).Except(nodes.Values.Where(n => n.DeletedAt != DateTime.MinValue).Select(n => n.Id)).Distinct().ToImmutableList();
                    foreach (var _ in Enumerable.Range(0, nodes.Count == 0 ? 1 : Next(3)))
                    {
                        var (inId, outId) = ids.IsEmpty || Next(12) == 0 ? (PickId(), PickId()) : (ids[Next(ids.Count)], ids[Next(ids.Count)]);
                        var key = new EdgeKey(nameof(UserLikesUserEdge), inId, outId);
                        var created = new UserLikesUserEdge(s_start, s_start, DateTime.MinValue, inId, outId, PickName(), "x");
                        var isThere = _rows.TryGetValue(new RDFTripleKey(inId, ToPredicate(true, key)), out var rows) && rows[^1] != null;
                        edges[key] = (isThere ? Next(12) / 3 : 3 * Next(12)) switch
                        {
                            0 => created with { DeletedAt = GetTime() },
                            1 or 2 => created with { UpdatedAt = GetTime() },
                            _ => created,
                        };
                    }

                    // Often with all the edges of what is deleted
                    foreach (var id in nodes.Values.Where(n => n.DeletedAt != DateTime.MinValue && Next(4) > 0).Select(n => n.Id))
                    {
                        foreach (var row in _rows.Where(r => r.Key.Subject == id && r.Value[^1] != null).Select(r => r.Key.Predicate).ToList())
                        {
                            if (HasInEdge.IsPredicate(row) || HasOutEdge.IsPredicate(row))
                            {
                                var ends = row.Split('#')[^2..];
                                edges[new EdgeKey(nameof(UserLikesUserEdge), ends[0], ends[1])] =
                                    new UserLikesUserEdge(s_start, s_start, GetTime(), ends[0], ends[1], "x", "x");
                            }
                        }
                    }

                    foreach (var id in nodes.Keys.Concat(edges.Keys.SelectMany(e => new[] { e.InId, e.OutId })).Append(PickId()).Distinct())
                    {
                        if (Next(nodes.GetValueOrDefault(id)?.Version.NodeVersion == 0 ? 20 : 4) == 0 && (nodes.GetValueOrDefault(id) ?? PickUser(id)) is { } user)
                        {
                            checks[id] = user;
                        }
                    }
                }

                // Mostly without checks for the nodes that have none, as otherwise most are refused
                var withoutChecks = Next(3) == 0;
                var unprotected = edges.Keys.SelectMany(e => new[] { e.InId, e.OutId }).Distinct().Where(id => !nodes.ContainsKey(id) && Next(20) > 0)
                    .Concat(nodes.Keys.Where(_ => Next(5) == 0)).ToImmutableList();
                var parts = nodes.Keys.Concat(checks.Keys).Concat(edges.Keys.SelectMany(e => new[] { e.InId, e.OutId })).Distinct()
                    .Select(id => ToPart(id, nodes.GetValueOrDefault(id), checks.GetValueOrDefault(id), edges, withoutChecks || unprotected.Contains(id)))
                    .Concat(edges.Values.Select(ToPart))
                    .ToList();
                Add("BeginPut", n => $"parts |-> <<{string.Join(",\n  ", parts.Select(p => p(n)))}>>");
                try
                {
                    await _graph.PutAsync(
                        new PutRequest(MutationId.Create("m"), [.. nodes.Values, .. edges.Values], [.. checks.Values], [], unprotected, withoutChecks), s_token);
                    Add("Wrote");
                }
                catch (Exception ex) when (ex is GraphlessDBConcurrencyException or GraphlessDBOperationException)
                {
                    Add("Failed", _ => $"isConflict |-> {ToText(ex is GraphlessDBConcurrencyException)}");
                }
            }

            private Func<Names, string> ToPart(string id, INode? node, INode? check, Dictionary<EdgeKey, IEdge> edges, bool isUnprotected)
            {
                var own = edges.Where(e => e.Key.InId == id || e.Key.OutId == id).ToImmutableList();
                var ownKeys = own.SelectMany(e => new[] { new RDFTripleKey(e.Key.InId, ToPredicate(true, e.Key)), new RDFTripleKey(e.Key.OutId, ToPredicate(false, e.Key)) })
                    .Where(k => k.Subject == id).ToImmutableList();
                Know(ownKeys);
                Know([ToNodeKey(id)]);
                var op = node == null ? "none" : node.Version.NodeVersion == 0 ? "create" : node.DeletedAt != DateTime.MinValue ? "delete" : "update";
                var version = (node ?? check)?.Version ?? new VersionDetail(0, 0);
                var touch = own.Count == 0 ? "none" : own.All(e => e.Value.DeletedAt != DateTime.MinValue) ? "removes" : "adds";
                var want = op is "none" or "delete" ? [] : ToRows(_factory.GetHasPropRDFTriples(node!));
                var extra = node == null ? [] : ToRows([_factory.GetHasBlobRDFTriple(node)]);
                var content = node == null ? null : ToContents(node).Text;
                return n => $"[type |-> \"node\", key |-> {n.ToNumber(ToNodeKey(id))}, op |-> \"{op}\", node |-> {version.NodeVersion}, edges |-> {version.AllEdgesVersion}, "
                    + $"touch |-> \"{touch}\", checked |-> {ToText(check != null)}, unprotected |-> {ToText(isUnprotected)}, content |-> {n.ToContent(content)}, "
                    + $"sides |-> <<{n.ToSet(OfSubject(id, $"{Graph}#{HasInEdge.Name}#{nameof(User)}#"))}, {n.ToSet(OfSubject(id, $"{Graph}#{HasOutEdge.Name}#{nameof(User)}#"))}>>, "
                    + $"own |-> {n.ToSet(ownKeys)}, props |-> {n.ToSet(OfSubject(id, $"{Graph}#{HasProp.Name}#{nameof(User)}#"))}, "
                    + $"want |-> {n.ToPairSet(want)}, extra |-> {n.ToPairSet(extra)}]";
            }

            private Func<Names, string> ToPart(IEdge edge)
            {
                var key = edge.ToEdgeKey();
                RDFTripleKey[] keys = [new(edge.InId, ToPredicate(true, key)), new(edge.OutId, ToPredicate(false, key))];
                Know(keys);
                var op = edge.DeletedAt != DateTime.MinValue ? "delete" : edge.CreatedAt == edge.UpdatedAt ? "create" : "update";
                var want = op == "delete" ? [] : ToRows(_factory.GetHasEdgePropRDFTriples(edge));
                var extra = op == "delete" ? ToRows(_factory.GetHadEdgeRDFTriples(edge)) : [];
                var content = ToContents(edge).Text;
                var (inPrefix, outPrefix) = ($"{Graph}#{HasInEdgeProp.Name}#{nameof(User)}#{key.TypeName}#", $"{Graph}#{HasOutEdgeProp.Name}#{nameof(User)}#{key.TypeName}#");
                return n =>
                {
                    // Every row for a property of the edge in one direction has one in the other
                    var tails = Keys.Where(k => (OfSubject(edge.InId, inPrefix)(k) || OfSubject(edge.OutId, outPrefix)(k))
                        && k.Predicate.EndsWith($"#{edge.InId}#{edge.OutId}", StringComparison.Ordinal)).Select(k => GetRest(k.Predicate, inPrefix)).Distinct();
                    var pairs = tails.Select(t => (n.ToNumber(new RDFTripleKey(edge.InId, inPrefix + t)), n.ToNumber(new RDFTripleKey(edge.OutId, outPrefix + t))));
                    return $"[type |-> \"edge\", keys |-> {n.ToSequence(keys)}, op |-> \"{op}\", content |-> {n.ToContent(content)}, "
                        + $"sides |-> <<{n.ToSet(OfSubject(edge.InId, inPrefix))}, {n.ToSet(OfSubject(edge.OutId, outPrefix))}>>, "
                        + $"pairs |-> {{{string.Join(",", pairs.SelectMany(p => new[] { $"<<{p.Item1},{p.Item2}>>", $"<<{p.Item2},{p.Item1}>>" }))}}}, "
                        + $"want |-> {n.ToPairSet(want)}, extra |-> {n.ToPairSet(extra)}]";
                };
            }

            private static IEnumerable<string> GetPartitions()
            {
                return Enumerable.Range(0, Partitions).Select(p => p.ToString(CultureInfo.InvariantCulture));
            }

            private Func<RDFTripleKey, bool> IsWanted(string partition, string prefix)
            {
                return k => k.Predicate.StartsWith(prefix, StringComparison.Ordinal) && _partitions.GetPartition(k.Subject) == partition;
            }

            private static Func<RDFTripleKey, bool> OfSubject(string subject, string prefix)
            {
                return k => k.Subject == subject && k.Predicate.StartsWith(prefix, StringComparison.Ordinal);
            }

            private static RDFTripleKey ToNodeKey(string id)
            {
                return new(id, new HasType(Graph, nameof(User), id).ToString());
            }

            private static string ToPredicate(bool isIn, EdgeKey key)
            {
                return $"{Graph}#{(isIn ? HasInEdge.Name : HasOutEdge.Name)}#{nameof(User)}#{key.TypeName}#{key.InId}#{key.OutId}";
            }

            private RDFTripleKey FromCursor(string cursor)
            {
                const string Edge = nameof(UserLikesUserEdge);
                const string Property = nameof(UserLikesUserEdge.LikedByUsername);
                return _cursors.Deserialize(cursor).GetRootNodeOrDefault() switch
                {
                    { HasType: { } c } => ToNodeKey(c.Subject),
                    { HasProp: { } c } => new RDFTripleKey(c.Subject, $"{Graph}#{HasProp.Name}#{nameof(User)}#{Username}#{c.PropertyValue}#{c.Subject}"),
                    { HasInEdge: { } c } => new RDFTripleKey(c.Subject, $"{Graph}#{HasInEdge.Name}#{nameof(User)}#{Edge}#{c.Subject}#{c.NodeOutId}"),
                    { HasOutEdge: { } c } => new RDFTripleKey(c.Subject, $"{Graph}#{HasOutEdge.Name}#{nameof(User)}#{Edge}#{c.NodeInId}#{c.Subject}"),
                    { HasInEdgeProp: { } c } => new RDFTripleKey(c.Subject, $"{Graph}#{HasInEdgeProp.Name}#{nameof(User)}#{Edge}#{Property}#{c.PropertyValue}#{c.Subject}#{c.NodeOutId}"),
                    { HasOutEdgeProp: { } c } => new RDFTripleKey(c.Subject, $"{Graph}#{HasOutEdgeProp.Name}#{nameof(User)}#{Edge}#{Property}#{c.PropertyValue}#{c.NodeInId}#{c.Subject}"),
                    _ => throw new NotSupportedException(),
                };
            }

            private static User ToUser(string id, string name)
            {
                return new(id, new VersionDetail(0, 0), s_start, s_start, DateTime.MinValue, name);
            }

            private DateTime GetTime()
            {
                return s_start.AddSeconds(Interlocked.Increment(ref _time));
            }

            private string PickId()
            {
                return GlobalId.Get<User>($"{Next(4)}");
            }

            private string PickName()
            {
                return Next(6) switch { 0 => "a", 1 => "ab", 2 => "b", 3 => s_longName, 4 => $"{s_longName}1", _ => $"{s_longName}2" };
            }

            // Mostly as it is, but sometimes as it was
            private User? PickUser(string id)
            {
                lock (_locker)
                {
                    if (!_rows.TryGetValue(ToNodeKey(id), out var rows))
                    {
                        return null;
                    }

                    return (Next(6) == 0 ? rows[Next(rows.Count)] : rows[^1]) is { } row ? (User)_factory.GetNode(row) : null;
                }
            }

            private void Know(IEnumerable<RDFTripleKey> keys)
            {
                lock (_locker)
                {
                    foreach (var key in keys)
                    {
                        Keys.Add(key);

                        // Every row has a node
                        Keys.Add(ToNodeKey(key.Subject));
                    }
                }
            }

            private List<(RDFTripleKey Key, Contents Row)> ToRows(IEnumerable<RDFTriple> rows)
            {
                var list = rows.Select(r => (r.AsKey(), ToContents(r))).ToList();
                Know(list.Select(r => r.Item1));
                return list;
            }

            // Of a node, without its version, which the store changes separately
            private Contents ToContents(IEntity entity)
            {
                if (entity is not INode node)
                {
                    return Know(new Contents(_factory.GetHasEdgeRDFTriples((IEdge)entity)[0].Object, null));
                }

                var contents = Know(new Contents(_factory.GetHasTypeRDFTriple(node with { Version = new VersionDetail(0, 0) }).Object, node.Version));
                var rows = ToRows(_factory.GetHasPropRDFTriples(node)).ConvertAll(r => r.Key).ToImmutableList();
                lock (_locker)
                {
                    RowsOf[contents.Text] = rows;
                }

                return contents;
            }

            private Contents ToContents(RDFTriple row)
            {
                if (HasType.IsPredicate(row.Predicate) || row.Predicate.StartsWith($"{Graph}#{HasBlob.Name}#", StringComparison.Ordinal))
                {
                    var version = row.VersionDetail ?? new VersionDetail(0, 0);
                    return ToContents(_factory.GetNode(row with { VersionDetail = version })) with { Version = row.VersionDetail };
                }

                // The value of a property begins with =, so that those which fit a filter can be found
                var isProperty = HasProp.IsPredicate(row.Predicate) || HasInEdgeProp.IsPredicate(row.Predicate) || HasOutEdgeProp.IsPredicate(row.Predicate);
                return Know(new Contents(isProperty ? $"={row.Object}" : row.Object, row.VersionDetail));
            }

            private Contents Know(Contents contents)
            {
                lock (_locker)
                {
                    Contents.Add(contents.Text);
                }

                return contents;
            }

            // ---------------------------------------------------------------------------------------------- The store

            private void Set(RDFTripleKey key, RDFTriple? row)
            {
                if (!_rows.TryGetValue(key, out var rows))
                {
                    rows = _rows[key] = [null];
                }

                rows.Add(row);
            }

            private RDFTriple? Read(RDFTripleKey key, bool lags)
            {
                return !_rows.TryGetValue(key, out var rows) ? null : lags && _random.Next(4) == 0 ? rows[_random.Next(rows.Count)] : rows[^1];
            }

            // Rows as an earlier version of the library wrote them: some for properties have other keys, and edges have no stamp
            private void MakeOld()
            {
                if (_random.Next(12) > 0)
                {
                    return;
                }

                var there = _rows.Where(r => r.Value[^1] != null).Select(r => r.Value[^1]!).ToList();
                if (there.FirstOrDefault(r => HasProp.IsPredicate(r.Predicate) && r.Predicate.Contains($"#{Username}#a", StringComparison.Ordinal)) is { } row)
                {
                    Change(row.AsKey(), null);
                    var old = row with { Predicate = row.Predicate.Replace($"#{Username}#a", $"#{Username}#A", StringComparison.Ordinal) };
                    Change(old.AsKey(), old);
                }

                if (there.FirstOrDefault(r => HasInEdge.IsPredicate(r.Predicate) && r.VersionDetail != null) is { } edge)
                {
                    var other = new RDFTripleKey(edge.Predicate.Split('#')[^1], edge.Predicate.Replace($"#{HasInEdge.Name}#", $"#{HasOutEdge.Name}#", StringComparison.Ordinal));

                    // It is not there while the graph is being cleared
                    if (Read(other, false) is { } otherRow)
                    {
                        Change(edge.AsKey(), edge with { VersionDetail = null });
                        Change(other, otherRow with { VersionDetail = null });
                    }
                }

                void Change(RDFTripleKey key, RDFTriple? value)
                {
                    Know([key]);
                    Set(key, value);
                    var contents = value == null ? null : ToContents(value);
                    Add("Other", n => $"key |-> {n.ToNumber(key)}, row |-> {n.ToRow(contents)}");
                }
            }

            private GetRDFTriplesResponse Get(GetRDFTriplesRequest request)
            {
                lock (_locker)
                {
                    Assert.AreEqual(Table, request.TableName);
                    Assert.IsFalse(request.Keys.IsEmpty);
                    MakeOld();
                    Know(request.Keys);
                    var items = request.Keys.ConvertAll(k => Read(k, !request.ConsistentRead));
                    var contents = items.ConvertAll(i => i == null ? null : ToContents(i));
                    Add("Read", n => $"keys |-> {n.ToSequence(request.Keys)}, consistent |-> {ToText(request.ConsistentRead)}, "
                        + $"items |-> <<{string.Join(",", contents.Select(n.ToRow))}>>");
                    return new GetRDFTriplesResponse(items, RDFTripleStoreConsumedCapacity.None());
                }
            }

            private QueryRDFTriplesResponse Query(string? partition, Func<RDFTripleKey, bool> isWanted, RDFTripleKey? start, bool forward, int limit, bool consistent)
            {
                lock (_locker)
                {
                    // Most runs have fewer than 300. One that gets this far never ends.
                    Assert.IsTrue(Lines.Count < 3000, "The calls do not finish");
                    MakeOld();
                    if (start != null)
                    {
                        Know([start]);
                    }

                    var rows = _rows
                        .Keys
                        .Where(isWanted)
                        .Where(k => start == null || (forward ? Compare(k, start) > 0 : Compare(k, start) < 0))
                        .Select(k => Read(k, partition != null || !consistent))
                        .OfType<RDFTriple>()
                        .Order(Comparer<RDFTriple>.Create((a, b) => forward ? Compare(a.AsKey(), b.AsKey()) : Compare(b.AsKey(), a.AsKey())))
                        .ToList();

                    // Those who want every row have to read on
                    var count = Math.Min(rows.Count, limit == 1000 && _random.Next(2) == 0 ? _random.Next(1, 4) : limit);
                    var more = count < rows.Count;
                    var items = rows.Take(count).ToImmutableList();
                    var contents = items.ConvertAll(i => (i.AsKey(), ToContents(i)));
                    Add("Query", n => $"index |-> {ToText(partition != null)}, wanted |-> {n.ToSet(isWanted)}, start |-> {n.ToNumber(start)}, limit |-> {limit}, "
                        + $"forward |-> {ToText(forward)}, consistent |-> {ToText(consistent)}, items |-> {n.ToPairs(contents)}, more |-> {ToText(more)}");
                    return new QueryRDFTriplesResponse(items, more, RDFTripleStoreConsumedCapacity.None());
                }

                static int Compare(RDFTripleKey a, RDFTripleKey b)
                {
                    var byPredicate = string.CompareOrdinal(a.Predicate, b.Predicate);
                    return byPredicate != 0 ? byPredicate : string.CompareOrdinal(a.Subject, b.Subject);
                }
            }

            private WriteRDFTriplesResponse Write(WriteRDFTriplesRequest request)
            {
                lock (_locker)
                {
                    MakeOld();
                    Assert.AreEqual(request.Items.Count, request.Items.Select(i => i.GetTableNameAndKey()).Distinct().Count(), "DynamoDB refuses these");
                    var writes = request.Items.ConvertAll(item =>
                    {
                        var (table, key) = (item.GetTableNameAndKey().TableName, item.GetTableNameAndKey().Key);
                        Assert.AreEqual(Table, table);
                        Know([key]);
                        var old = Read(key, false);
                        var (condition, isDone, row) = item switch
                        {
                            { Add: { } add } => (null, "put", add.Item),
                            { Update: { } update } => (update.VersionDetailCondition, "put", update.Item),
                            { Delete: { } delete } => (delete.VersionDetailCondition, "remove", null),
                            { UpdateAllEdgesVersion: { } update } => (update.VersionDetailCondition, "edges", WithEdges(old, update.AllEdgesVersion)),
                            { IncrementAllEdgesVersion: { } increment } => (increment.VersionDetailCondition, "count", WithEdges(old, (old?.VersionDetail?.AllEdgesVersion + 1) ?? 0)),
                            { CheckRDFTripleVersion: { } check } => (check.VersionDetailCondition, "check", old),
                            _ => throw new NotSupportedException(),
                        };
                        var holds = item.Add != null
                            ? old == null
                            : old != null
                                && (condition!.NodeVersion == null || condition.NodeVersion == old.VersionDetail?.NodeVersion)
                                && (condition.AllEdgesVersion == null || condition.AllEdgesVersion == old.VersionDetail?.AllEdgesVersion);
                        var contents = isDone == "put" ? ToContents(row!) : null;
                        return (Key: key, Holds: holds, IsDone: isDone, Row: row, Text: (Func<Names, string>)(n =>
                            $"[key |-> {n.ToNumber(key)}, condition |-> {(condition == null ? "<<0,0,0>>" : $"<<1,{condition.NodeVersion ?? -2},{condition.AllEdgesVersion ?? -2}>>")}, "
                                + $"do |-> \"{isDone}\", row |-> {(isDone == "edges" ? $"<<0,0,{item.UpdateAllEdgesVersion!.AllEdgesVersion}>>" : n.ToRow(contents))}]"));
                    });

                    var isAtomic = !request.DisableTransaction;
                    var ok = !isAtomic || writes.TrueForAll(w => w.Holds);
                    foreach (var write in writes.Where(w => ok && w.IsDone != "check"))
                    {
                        Set(write.Key, write.Row);
                    }

                    Add("Write", n => $"writes |-> {{{string.Join(",\n  ", writes.Select(w => w.Text(n)))}}}, atomic |-> {ToText(isAtomic)}, ok |-> {ToText(ok)}");
                    return ok ? new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None()) : throw new GraphlessDBConcurrencyException("Conflict");
                }

                static RDFTriple? WithEdges(RDFTriple? row, int edges)
                {
                    return row == null ? null : row with { VersionDetail = row.VersionDetail! with { AllEdgesVersion = edges } };
                }
            }

            private int Next(int count)
            {
                lock (_locker)
                {
                    return _random.Next(count);
                }
            }
#pragma warning restore CA5394

            private static string ToText(bool value)
            {
                return value ? "TRUE" : "FALSE";
            }

            private void Add(string kind, Func<Names, string>? fields = null)
            {
                lock (_locker)
                {
                    var by = _by.Value;
                    Lines.Add(n => $"[by |-> {by}, kind |-> \"{kind}\"{(fields == null ? string.Empty : ", ")}{fields?.Invoke(n)}]");
                }
            }

            private sealed class Settings : IGraphSettingsService
            {
                public GraphSettings GetGraphSettings()
                {
                    return new(Table, Graph, Partitions, "byPredicate", "byObject");
                }
            }

            /// <summary>
            /// Does each request at one moment, which other requests can come before.
            /// </summary>
            private sealed class Store(Recording recording) : IRDFTripleStore
            {
                public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
                {
                    return DoAsync(() => recording.Get(request));
                }

                public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
                {
                    Assert.AreEqual(Table, request.TableName);
                    return DoAsync(() => recording.Query(
                        null, OfSubject(request.Subject, request.PredicateBeginsWith), request.ExclusiveStartKey, request.ScanIndexForward, request.Limit, request.ConsistentRead));
                }

                public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
                    QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
                {
                    Assert.AreEqual(Table, request.TableName);
                    var start = request.ExclusiveStartKey;
                    Assert.IsTrue(start == null || start.Partition == request.Partition);
                    return DoAsync(() => recording.Query(
                        request.Partition,
                        recording.IsWanted(request.Partition, request.PredicateBeginsWith),
                        start == null ? null : new RDFTripleKey(start.Subject, start.Predicate),
                        request.ScanIndexForward,
                        request.Limit,
                        request.ConsistentRead));
                }

                public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
                {
                    return DoAsync(() => recording.Write(request));
                }

                public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
                {
                    throw new NotSupportedException();
                }

                public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
                {
                    throw new NotSupportedException();
                }

                private static async Task<T> DoAsync<T>(Func<T> handle)
                {
                    await Task.Yield();
                    var response = handle();
                    await Task.Yield();
                    return response;
                }
            }
        }

        // The beginning of the keys that are wanted, and which values are if the keys do not say
        private sealed record Filter(string KeyPrefix, Func<string, bool>? IsMatch);

        private sealed record Query(Func<RDFTripleKey, bool> IsWanted, string? Subject, string Prefix, Filter Filter);
    }
}
