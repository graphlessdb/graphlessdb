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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Query;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.VisualStudio.TestTools.UnitTesting;
using EdgesQuery = GraphlessDB.Query.FluentEdgeConnectionQuery<GraphlessDB.Tests.TestGraph, GraphlessDB.Tests.UserLikesUserEdge, GraphlessDB.Tests.User, GraphlessDB.Tests.User>;
using GraphQuery = GraphlessDB.Query.FluentGraphQuery<GraphlessDB.Tests.TestGraph>;
using NodeOrDefaultQuery = GraphlessDB.Query.FluentNodeOrDefaultQuery<GraphlessDB.Tests.TestGraph, GraphlessDB.Tests.User>;
using NodesQuery = GraphlessDB.Query.FluentNodeConnectionQuery<GraphlessDB.Tests.TestGraph, GraphlessDB.Tests.User>;
using QueryTree = GraphlessDB.Collections.ImmutableTree<string, GraphlessDB.Query.GraphQueryNode>;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Records what queries ask the graph for, for TLC to check that QueryCalls.tla allows it.
    /// utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class QueryCallTraceTests
    {
        private const int RunCount = 80;
        private const string Likes = nameof(UserLikesUserEdge);

        [TestMethod]
        [Timeout(120000)]
        public async Task QueryRunsAreRecorded()
        {
            var recordings = Enumerable.Range(StoreCallTraceTests.FirstSeed, RunCount).Select(seed => new Recording(seed)).ToList();
            await Task.WhenAll(recordings.Select(r => r.RunAsync()));

            // Things have the same numbers in every run. Each line is written twice, as the first time finds what there is to number.
            var names = new Names(recordings);
            recordings.ForEach(r => r.Lines.ForEach(line => line(names)));
            var runs = recordings.ConvertAll(r => r.Lines.ConvertAll(line => line(names)));
            await StoreCallTraceTests.WriteAsync("TraceQuery", "TraceQueryCalls", runs, """
                  Callers = {1, 2, 3}  Design = "Fixed"
                  InOf <- RecordedIn  OutOf <- RecordedOut  NodeOfRow <- RecordedNodes  EdgeOfRow <- RecordedEdges  RowOfNode <- RecordedRows
                """, names.Definitions);
            StoreCallTraceTests.AssertCovers(runs, "Begin", "Answer", "Found", "NotFound", "BeginPass", "Sent", "Passed", "Refused");
            foreach (var part in new[] { "one", "list", "edges", "ends", "where", "first", "single", "zip" })
            {
                Assert.IsTrue(runs.Any(run => run.Any(l => l.Contains($"op |-> \"{part}\"", StringComparison.Ordinal))), $"There was no {part}");
            }
        }

        /// <summary>
        /// Numbers for nodes and edges, for what they contain, and for the parts of cursors.
        /// </summary>
        private sealed class Names(IReadOnlyCollection<Recording> recordings)
        {
            private readonly Dictionary<object, int> _keys = [];
            private readonly Dictionary<IEntity, int> _contents = recordings.SelectMany(r => r.Contents).Distinct().Select((e, i) => (e, i)).ToDictionary(e => e.e, e => e.i + 1);
            private readonly Dictionary<string, (int Number, CursorNode Node)> _rows = [];
            private readonly IGraphCursorSerializationService _cursors = recordings.First().Cursors;

            public string Definitions
            {
                get
                {
                    var rowsOfNodes = _keys.Keys.ToList().ConvertAll(k => k is string id ? ToRow(GetRowOf(id)) : 0);
                    var rows = _rows.Values.OrderBy(r => r.Number).Select(r => GetOwner(r.Node)).ToList();
                    var nodes = rows.ConvertAll(r => ToKey(r.NodeId));
                    var edges = rows.ConvertAll(r => r.Edge == null ? 0 : ToKey(r.Edge));
                    var ends = _keys.Keys.OfType<EdgeKey>().ToList().ToDictionary(ToKey, e => (In: ToKey(e.InId), Out: ToKey(e.OutId)));
                    var keys = Enumerable.Range(1, _keys.Count).ToList();
                    return $"""
                        RecordedIn == TLCEval({ToSequence(keys, k => $"{ends.GetValueOrDefault(k).In}")})
                        RecordedOut == TLCEval({ToSequence(keys, k => $"{ends.GetValueOrDefault(k).Out}")})
                        RecordedNodes == TLCEval({ToSequence(nodes, n => $"{n}")})
                        RecordedEdges == TLCEval({ToSequence(edges, e => $"{e}")})
                        RecordedRows == TLCEval({ToSequence(rowsOfNodes, r => $"{r}")})
                        """;
                }
            }

            private static CursorNode GetRowOf(string id)
            {
                return CursorNode.Empty with { HasType = new HasTypeCursor(id, "0", []) };
            }

            private static (string NodeId, EdgeKey? Edge) GetOwner(CursorNode node)
            {
                return node switch
                {
                    { HasType: { } c } => (c.Subject, null),
                    { HasProp: { } c } => (c.Subject, null),
                    { HasInEdge: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.Subject, c.NodeOutId)),
                    { HasInEdgeProp: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.Subject, c.NodeOutId)),
                    { HasOutEdge: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.NodeInId, c.Subject)),
                    { HasOutEdgeProp: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.NodeInId, c.Subject)),
                    _ => throw new NotSupportedException(),
                };
            }

            public int ToKey(object key)
            {
                if (key is EdgeKey edge)
                {
                    ToKey(edge.InId);
                    ToKey(edge.OutId);
                }
                else
                {
                    ToRow(GetRowOf((string)key));
                }

                return _keys.TryGetValue(key, out var number) ? number : _keys[key] = _keys.Count + 1;
            }

            public int ToContent(IEntity? entity)
            {
                return entity == null ? 0 : _contents[entity];
            }

            public string ToFits(Func<IEntity, bool> isMatch)
            {
                return $"{{{string.Join(",", _contents.Where(c => isMatch(c.Key)).Select(c => c.Value))}}}";
            }

            private int ToRow(CursorNode node)
            {
                var text = _cursors.Serialize(Cursor.Create(node));
                return _rows.TryGetValue(text, out var row) ? row.Number : (_rows[text] = (_rows.Count + 1, node)).Number;
            }

            public string ToCursor(string? cursor)
            {
                return string.IsNullOrEmpty(cursor) ? "<<>>" : $"<<{string.Join(",", ToParts(_cursors.Deserialize(cursor)))}>>";
            }

            private IEnumerable<int> ToParts(Cursor cursor)
            {
                var node = cursor.GetRootNode();
                var children = cursor.GetSubTrees(cursor.GetRootKey());
                var part = node.EndOfData != null ? -1 : node.Indexed != null ? -10 - node.Indexed.Index : ToRow(node);
                return [part, children.Count, .. children.SelectMany(ToParts)];
            }

            public string ToItem(string? cursor, object key, IEntity? entity)
            {
                return $"[cur |-> {ToCursor(cursor)}, key |-> {ToKey(key)}, val |-> {ToContent(entity)}]";
            }
        }

        private static string ToSequence<T>(IEnumerable<T> items, Func<T, string> toText)
        {
            return $"<<{string.Join(",", items.Select(toText))}>>";
        }

        private static string ToText(bool value)
        {
            return value ? "TRUE" : "FALSE";
        }

        private static EdgeKey GetEdgeKey(IEdge edge)
        {
            return new(edge.GetType().Name, edge.InId, edge.OutId);
        }

        private static object GetKey(IEntity entity)
        {
            return entity switch { IEdge edge => GetEdgeKey(edge), INode node => node.Id, _ => throw new NotSupportedException() };
        }

        /// <summary>
        /// A part of a query, as the specification has it.
        /// </summary>
        private sealed record Part(string Op, ImmutableList<Part> Below, Func<Names, string>? Fields = null)
        {
            public ImmutableList<Part> All => [this, .. Below.SelectMany(b => b.All)];

            public static string ToText(Part query, Names names)
            {
                var next = 1;
                string Write(Part part)
                {
                    var below = new List<string>();
                    var numbers = new List<int>();
                    foreach (var child in part.Below)
                    {
                        numbers.Add(++next);
                        below.Add(Write(child));
                    }

                    var text = $"[op |-> \"{part.Op}\", below |-> {ToSequence(numbers, n => $"{n}")}{(part.Fields == null ? "" : ", ")}{part.Fields?.Invoke(names)}]";
                    return string.Join(", ", below.Prepend(text));
                }

                return $"<<{Write(query)}>>";
            }
        }

        /// <summary>
        /// A filter, as the specification has it. Each part of it has steps.
        /// </summary>
        private sealed record Fit(Func<IEntity, bool>? IsMatch, params ImmutableList<Step>[] Parts)
        {
            public static readonly Fit Always = new((Func<IEntity, bool>?)null);

            public string ToText(Names names)
            {
                return $"[any |-> {QueryCallTraceTests.ToText(IsMatch == null)}, fits |-> {(IsMatch == null ? "{}" : names.ToFits(IsMatch))}, " +
                    $"parts |-> {ToSequence(Parts, p => ToSequence(p, s => s.ToText(names)))}]";
            }
        }

        private sealed record Step(string Type, string What, bool IsIn, Fit Filter)
        {
            public string ToText(Names names)
            {
                return $"[type |-> \"{Type}\", what |-> \"{What}\", isIn |-> {QueryCallTraceTests.ToText(IsIn)}, filter |-> {Filter.ToText(names)}]";
            }
        }

        private sealed record Nodes(Part Part, Func<GraphQuery, NodesQuery> Build);

        private sealed record Edges(Part Part, Func<GraphQuery, EdgesQuery> Build);

        private sealed record Node(Part Part, Func<GraphQuery, FluentNodeQuery<TestGraph, User>>? Build, Func<GraphQuery, NodeOrDefaultQuery>? BuildOrDefault);

        private sealed record Edge(
            Part Part,
            Func<GraphQuery, FluentEdgeQuery<TestGraph, UserLikesUserEdge, User, User>>? Build,
            Func<GraphQuery, FluentEdgeOrDefaultQuery<TestGraph, UserLikesUserEdge, User, User>>? BuildOrDefault);

        // The users that a user likes, or that like the user, must all match
        private sealed class UserWithEdgesFilter : INodeFilter
        {
            public DateTimeFilter? CreatedAt { get; set; }

            public StringFilter? Username { get; set; }

            public IEdgeFilter? Likes { get; set; }

            public IEdgeFilter? LikedBy { get; set; }
        }

        private sealed class LikesFilter : IEdgeFilter
        {
            public StringFilter? LikesUsername { get; set; }

            public INodeFilter? In { get; set; }

            public INodeFilter? Out { get; set; }

            public EdgeFilter? GetEdgeFilter()
            {
                return new EdgeFilter(
                    QueryCallTraceTests.Likes, nameof(User), nameof(User), In, Out, LikesUsername == null ? [] : [new ValueFilterItem(nameof(LikesUsername), LikesUsername)]);
            }
        }

        /// <summary>
        /// Three callers at once, which run freely, of a graph with a few users who like each other.
        /// </summary>
        private sealed class Recording
        {
            private static readonly string[] s_usernames = ["a", "ab", "b", "ba"];
            private static readonly CancellationToken s_token = CancellationToken.None;

            private readonly Random _random;
            private readonly Lock _locker = new();
            private readonly AsyncLocal<int> _by = new();
            private readonly ServiceProvider _services;
            private readonly ImmutableList<string> _ids = [.. Enumerable.Range(0, 5).Select(i => GlobalId.Get<User>($"id{i}"))];

            public Recording(int seed)
            {
#pragma warning disable CA5394 // Not used for security
                _random = new Random(seed);
                var services = new ServiceCollection()
                    .AddGraphlessDBGraphOptions(o => (o.TableName, o.GraphName, o.PartitionCount) = ("t", "g", 2))
                    .AddGraphEntityTypeNativeServiceOptions(o =>
                    {
                        o.TypeMappings.Add(nameof(User), typeof(User));
                        o.TypeMappings.Add(Likes, typeof(UserLikesUserEdge));
                    })
                    .AddGraphlessDBEntitySerializerOptions(o => o.JsonContext = GraphlessDBTestContext.Default)
                    .AddLogging()
                    .AddGraphlessDBWithInMemoryDB();
                services.RemoveAll<IGraphSettingsService>().AddSingleton<IGraphSettingsService, Settings>();
                services.RemoveAll<IGraphQueryablePropertyService>().AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>();
                var graph = services.Last(s => s.ServiceType == typeof(IGraphQueryService));
                var store = services.Last(s => s.ServiceType == typeof(IRDFTripleStore));
                services.AddScoped<IGraphQueryService>(p => new Graph(this, (IGraphQueryService)ActivatorUtilities.CreateInstance(p, graph.ImplementationType!)));
                services.AddScoped(p => Store.Create(this, (IRDFTripleStore)ActivatorUtilities.CreateInstance(p, store.ImplementationType!)));
                _services = services.BuildServiceProvider();
                using var scope = _services.CreateScope();
                Cursors = scope.ServiceProvider.GetRequiredService<IGraphCursorSerializationService>();
            }

            public IGraphCursorSerializationService Cursors { get; }

            public List<Func<Names, string>> Lines { get; } = [];

            public HashSet<IEntity> Contents { get; } = [];

            public async Task RunAsync()
            {
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await Task.WhenAll(Enumerable.Range(1, 3).Select(by => Task.Run(async () =>
                {
                    _by.Value = by;
                    if (by == 1)
                    {
                        // The others start with something there
                        try
                        {
                            for (var i = 0; i < 4; i++)
                            {
                                await PutAsync(true);
                            }
                        }
                        finally
                        {
                            started.SetResult();
                        }
                    }

                    await started.Task;
                    for (var i = 0; i < 6; i++)
                    {
                        await (Next(20) switch
                        {
                            0 => PassAsync("clear", g => g.Graph<TestGraph>().Clear().ExecuteAsync(s_token)),
                            1 => PassAsync("housekeeping", g => g.HouseKeepingService.RunHouseKeepingAsync(s_token)),
                            < 5 => PutAsync(false),
                            < 10 => PageAsync(RandomNodes(2)),
                            < 14 => PageAsync(RandomEdges(2)),
                            < 18 => OneAsync(RandomNode(2)),
                            _ => OneAsync(RandomEdge(2)),
                        });
                    }
                })));
                await _services.DisposeAsync();
            }

            private int Next(int count)
            {
                lock (_locker)
                {
                    return _random.Next(count);
                }
            }

            private T Pick<T>(params ReadOnlySpan<T> items)
            {
                return items[Next(items.Length)];
            }

            private void Add(string kind, Func<Names, string>? fields = null)
            {
                var by = _by.Value;
                lock (_locker)
                {
                    Lines.Add(n => $"[by |-> {by}, kind |-> \"{kind}\"{(fields == null ? "" : ", ")}{fields?.Invoke(n)}]");
                }
            }

            private void Know(IEnumerable<IEntity?> entities)
            {
                lock (_locker)
                {
                    Contents.UnionWith(entities.OfType<IEntity>());
                }
            }

            private async Task<T> UseAsync<T>(Func<IGraphDB, Task<T>> useAsync)
            {
                await using var scope = _services.CreateAsyncScope();
                return await useAsync(scope.GraphDB());
            }

            // Puts, clears and housekeeping, which go on to the graph or the store as they are
            private async Task PassAsync(string what, Func<IGraphDB, Task> doAsync)
            {
                Add("BeginPass", _ => $"what |-> \"{what}\"");
                try
                {
                    await UseAsync(async g => { await doAsync(g); return true; });
                }
                catch (Exception ex) when (ex is GraphlessDBConcurrencyException or GraphlessDBOperationException or NotSupportedException)
                {
                    Add("Refused");
                    return;
                }

                Add("Passed");
            }

            public async Task SendAsync(string what, Func<Task> sendAsync)
            {
                await Task.Yield();
                var isOk = false;
                try
                {
                    await sendAsync();
                    isOk = true;
                }
                finally
                {
                    Add("Sent", _ => $"what |-> \"{what}\", isOk |-> {ToText(isOk)}");
                }
            }

            private async Task PutAsync(bool isFirst)
            {
                var ids = _ids.Where(_ => Next(isFirst ? 4 : 3) > 0).ToImmutableList();
                var there = await UseAsync(g => Unrecorded(g, ids));
                var users = there.Values.ToImmutableList();
                var entities = (isFirst && there.IsEmpty ? 0 : Next(5)) switch
                {
                    0 => ids.ConvertAll<IEntity>(id => there.GetValueOrDefault(id) is { } u
                        ? u with { Username = Pick<string>(s_usernames), UpdatedAt = u.UpdatedAt.AddSeconds(1) }
                        : User.New(Pick<string>(s_usernames)) with { Id = id }),
                    1 when !isFirst => [.. users.Take(1).Select(u => u with { DeletedAt = DateTime.UtcNow })],
                    _ => [.. users.SelectMany(a => users.Where(_ => Next(3) == 0).Select(b => UserLikesUserEdge.New(a, b)))
                        .Select(e => Next(8) == 0 ? e with { DeletedAt = DateTime.UtcNow } : e).DistinctBy(e => e.ToKey())],
                };
                var (all, byProp, without) = (Next(4) == 0, Next(12) == 0, Next(3));
                var checks = users.Take(2).Select(u => new EdgeByPropCheck(Likes, u.Id, nameof(UserLikesUserEdge.LikesUsername), "zz", false)).ToImmutableList();
                var id = MutationId.Create(Guid.NewGuid().ToString());
                var hasId = Next(2) == 0;
                var checkedNodes = all ? users.Take(1).ToImmutableList() : [];
                var what = Describe(new PutRequest(id, entities, [.. checkedNodes], byProp ? checks : [], without == 1 ? ids : [], without == 0), hasId);
                var (isList, isSpread) = (Next(2) == 0, Next(2) == 0);
                await PassAsync(what, async g =>
                {
                    var graph = g.Graph<TestGraph>();
                    var put = isList ? graph.Put(entities) : graph.Put((IEntity[])[.. entities]);
                    put = !all ? put : isSpread ? put.WithAllEdgesCheckForNodes([.. checkedNodes]) : put.WithAllEdgesCheckForNodes(checkedNodes);
                    put = !byProp ? put : isSpread ? put.WithEdgeByPropCheckForNodes([.. checks]) : put.WithEdgeByPropCheckForNodes(checks);
                    put = without switch
                    {
                        0 => put.WithNoEdgeChecksForAllNodes(),
                        1 => isSpread ? put.WithNoEdgesChecksForNodeIds([.. ids]) : put.WithNoEdgesChecksForNodeIds(ids),
                        _ => put,
                    };
                    await (hasId ? put.ExecuteAsync(id, s_token) : put.ExecuteAsync(s_token));
                });
            }

            private readonly Dictionary<MutationId, int> _givenIds = [];

            // What a put is for. An id that it was not given is any new one.
            public string Describe(PutRequest request, bool? isGiven = null)
            {
                int number;
                lock (_locker)
                {
                    if (isGiven == true)
                    {
                        _givenIds.Add(request.MutationId, _givenIds.Count + 1);
                    }

                    number = _givenIds.GetValueOrDefault(request.MutationId);
                }

                static string Show(IEntity e)
                {
                    return $"{(e is IEdge edge ? $"{edge.InId}>{edge.OutId}" : $"{((User)e).Id}:{((User)e).Username}")}{(e.DeletedAt == DateTime.MinValue ? "" : "-")}";
                }

                return $"put {number} {string.Join(",", request.PutEntities.Select(Show))}; {string.Join(",", request.AllEdgesCheckForNodes.Select(Show))}; " +
                    $"{string.Join(",", request.EdgeByPropChecks.Select(c => c.InId))}; {string.Join(",", request.NoEdgeChecksForNodeIds)}; {request.WithoutNodeEdgeChecks}";
            }

            private readonly AsyncLocal<bool> _isHidden = new();

            private async Task<ImmutableDictionary<string, User>> Unrecorded(IGraphDB graph, ImmutableList<string> ids)
            {
                _isHidden.Value = true;
                var users = await Task.WhenAll(ids.Select(id => graph.Graph<TestGraph>().UserOrDefault(id).GetAsync(true, s_token)));
                _isHidden.Value = false;
                return users.OfType<User>().ToImmutableDictionary(u => u.Id);
            }

            // An answer from the graph, which other requests can come before
            public async Task<T> AskAsync<T>(Func<Task<T>> askAsync, Func<Names, string> request, Func<T, IEnumerable<IEntity?>> entities, Func<T, Names, string> toAnswer)
            {
                if (_isHidden.Value)
                {
                    return await askAsync();
                }

                await Task.Yield();
                var answer = await askAsync();
                await Task.Yield();
                Know(entities(answer));
                Add("Answer", n => $"request |-> [{request(n)}], answer |-> {toAnswer(answer, n)}");
                return answer;
            }

            // -----------------------------------------------------------------
            // Queries, and what the specification has for each

            private static string FilterFields(Fit? fit, Names names)
            {
                return $"isFiltered |-> {ToText(fit != null)}, filter |-> {(fit ?? Fit.Always).ToText(names)}";
            }

            private Nodes RandomNodes(int depth)
            {
                switch (depth == 0 ? 0 : Next(7))
                {
                    case 0 or 1:
                        var direction = Pick<OrderDirection?>(null, OrderDirection.Asc, OrderDirection.Desc);
                        var (filter, fit, condition) = RandomNodeFilter(1);
                        // The rows of the property are read if there is an order, or something in the filter that the store can do
                        var what = direction == null && string.IsNullOrEmpty(condition) ? nameof(User) : $"{nameof(User)}/Username/{direction ?? OrderDirection.Asc}/{condition}";
                        var order = direction == null ? null : new UserOrder { Username = direction };
                        return new(
                            new("list", [], n => $"what |-> \"{what}\", {FilterFields(fit, n)}"),
                            filter is UserFilter or null && Next(2) == 0
                                ? g => g.Nodes<User, UserFilter, UserOrder>(c => c with { Filter = (UserFilter?)filter, Order = order })
                                : g => g.Nodes<User>(c => c with { Filter = filter, Order = order }));
                    case 2:
                        var below = RandomNodes(depth - 1);
                        var (value, how) = (Pick<string>(s_usernames), Next(4));
                        var isAsked = how < 2;
                        bool IsMatch(IEntity e)
                        {
                            return e is User u && u.Username != value;
                        }

                        var kept = isAsked ? new Fit(null, [new Step("ask", "", false, new Fit(IsMatch))]) : new Fit(IsMatch);
                        async Task<bool> AskAsync(GraphQuery g, User user, bool consistent)
                        {
                            return await g.UserOrDefault(user.Id).GetAsync(consistent, s_token) is { } u && IsMatch(u);
                        }

                        return new(
                            new("where", [below.Part], n => FilterFields(kept, n)),
                            g => how switch
                            {
                                0 => below.Build(g).WhereAsync(c => AskAsync(c.Graph, c.Item.Node, c.UseConsistentRead)),
                                1 => below.Build(g).WhereNodeAsync(c => AskAsync(c.Graph, c.Item, c.UseConsistentRead)),
                                2 => below.Build(g).Where(c => IsMatch(c.Item.Node)),
                                _ => below.Build(g).WhereNode(c => IsMatch(c.Item)),
                            });
                    case 3:
                        var (left, right) = (RandomNodes(depth - 1), RandomNodes(depth - 1));
                        return new(new("zip", [left.Part, right.Part], n => FilterFields(null, n)), g => left.Build(g).Zip(right.Build(g)));
                    default:
                        var edges = RandomEdges(depth - 1);
                        var kind = Next(3);
                        var (endFilter, endFit, _) = kind == 2 ? RandomNodeFilter(1) : (null, null, "");
                        return new(
                            new("ends", [edges.Part], n => $"targets |-> {kind switch { 0 => "<<1>>", 1 => "<<2>>", _ => "<<1, 2>>" }}, isOne |-> FALSE, {FilterFields(endFit, n)}"),
                            g => kind switch
                            {
                                0 => edges.Build(g).InFromEdges(),
                                1 => edges.Build(g).OutFromEdges(),
                                _ => edges.Build(g).InAndOutFromEdges(c => c with { Filter = endFilter }),
                            });
                }
            }

            private Edges RandomEdges(int depth)
            {
                if (depth > 0 && Next(5) == 0)
                {
                    var below = RandomEdges(depth - 1);
                    var (value, how) = (Pick<string>(s_usernames), Next(4));
                    bool IsMatch(IEntity e)
                    {
                        return e is UserLikesUserEdge u && u.LikesUsername != value;
                    }

                    return new(
                        new("where", [below.Part], n => FilterFields(new Fit(IsMatch), n)),
                        g => how switch
                        {
                            0 => below.Build(g).WhereAsync(c => Task.FromResult(IsMatch(c.Item.Node))),
                            1 => below.Build(g).WhereEdgeAsync(c => Task.FromResult(IsMatch(c.Item))),
                            2 => below.Build(g).Where(c => IsMatch(c.Item.Node)),
                            _ => below.Build(g).WhereEdge(c => IsMatch(c.Item)),
                        });
                }

                var kind = Next(3);
                var overload = Next(3);
                var order = Pick<UserLikesUserEdgeOrder?>(null, new() { LikesUsername = OrderDirection.Asc }, new() { LikesUsername = OrderDirection.Desc });
                var (filter, fit, condition) = RandomEdgeFilter();
                var orderText = order == null ? "" : $"LikesUsername {order.LikesUsername}";
                Part GetPart(Part below, string type)
                {
                    return new("edges", [below], n => $"what |-> \"{kind switch { 0 => "In", 1 => "Out", _ => "InAndOut" }}/{nameof(User)}/{type}/{orderText}/{condition}\", {FilterFields(fit, n)}");
                }

                ToEdgeConnectionOptions With(ToEdgeConnectionOptions c)
                {
                    return c with { Order = order, Filter = filter };
                }

                EdgeConnectionOptions WithEdge(EdgeConnectionOptions c)
                {
                    return c with { Order = order, Filter = filter };
                }

                EdgeConnectionOptions<LikesFilter, UserLikesUserEdgeOrder> WithTyped(EdgeConnectionOptions<LikesFilter, UserLikesUserEdgeOrder> c)
                {
                    return c with { Order = order, Filter = filter };
                }

                if (Next(3) == 0)
                {
                    var node = RandomNode(depth);
                    return node.Build != null
                        ? new(GetPart(node.Part, Likes), g => (kind, overload) switch
                        {
                            (0, 0) => node.Build(g).InToEdges<UserLikesUserEdge, User, LikesFilter, UserLikesUserEdgeOrder>(WithTyped),
                            (0, _) => node.Build(g).InToEdges<UserLikesUserEdge, User>(WithEdge),
                            (1, 0) => node.Build(g).OutToEdges<UserLikesUserEdge, User, LikesFilter, UserLikesUserEdgeOrder>(WithTyped),
                            (1, _) => node.Build(g).OutToEdges<UserLikesUserEdge, User>(WithEdge),
                            _ => node.Build(g).InAndOutToEdges<UserLikesUserEdge>(With),
                        })
                        : new(GetPart(node.Part, Likes), g => (kind, overload) switch
                        {
                            (0, 0) => node.BuildOrDefault!(g).InToEdges<UserLikesUserEdge, User, LikesFilter, UserLikesUserEdgeOrder>(WithTyped),
                            (0, 1) => FromRelay(node.BuildOrDefault!(g)).InToEdges<UserLikesUserEdge, User>(With),
                            (0, _) => node.BuildOrDefault!(g).InToEdges<UserLikesUserEdge, User>(WithEdge),
                            (1, 0) => node.BuildOrDefault!(g).OutToEdges<UserLikesUserEdge, User, LikesFilter, UserLikesUserEdgeOrder>(WithTyped),
                            (1, 1) => FromRelay(node.BuildOrDefault!(g)).OutToEdges<UserLikesUserEdge, User>(With),
                            (1, _) => node.BuildOrDefault!(g).OutToEdges<UserLikesUserEdge, User>(WithEdge),
                            _ => node.BuildOrDefault!(g).InAndOutToEdges<UserLikesUserEdge>(With),
                        });
                }

                var nodes = RandomNodes(depth);
                return new(GetPart(nodes.Part, Likes), g => kind switch
                {
                    0 => nodes.Build(g).InToEdges<UserLikesUserEdge, User>(With),
                    1 => nodes.Build(g).OutToEdges<UserLikesUserEdge, User>(With),
                    _ => nodes.Build(g).InAndOutToEdges<UserLikesUserEdge>(With),
                });
            }

            private static FluentNodeOrDefaultFromRelayNodeOrDefaultQuery<TestGraph, User> FromRelay(NodeOrDefaultQuery query)
            {
                return new(query.GraphQueryService, query.Query, query.Key);
            }

            private Node RandomNode(int depth)
            {
                var isNeeded = Next(2) == 0;
                var id = Pick([.. _ids]);
                switch (Next(depth == 0 ? 3 : 7))
                {
                    case 0 or 1:
                        var part = new Part("one", [], n => $"type |-> \"node\", key |-> {n.ToKey(id)}, version |-> 0, isNeeded |-> {ToText(isNeeded)}");
                        var isByNode = Next(2) == 0;
                        return isNeeded
                            ? new(part, g => isByNode ? g.Node(User.New("") with { Id = id }) : g.Node<User>(id), null)
                            : new(part, null, g => g.NodeOrDefault<User>(id));
                    case 2:
                        var version = Next(3);
                        return new(new("one", [], n => $"type |-> \"version\", key |-> {n.ToKey(id)}, version |-> {version}, isNeeded |-> TRUE"), g => g.NodeVersion<User>(id, version), null);
                    case 3 when RandomEdge(depth - 1) is { Build: { } build } edge:
                        var isIn = Next(2) == 0;
                        return new(
                            new("ends", [edge.Part], n => $"targets |-> {(isIn ? "<<1>>" : "<<2>>")}, isOne |-> TRUE, {FilterFields(null, n)}"),
                            g => isIn ? build(g).InFromEdge() : build(g).OutFromEdge(),
                            null);
                    default:
                        var below = RandomNodes(depth - 1);
                        var isFirst = Next(3) > 0;
                        var above = new Part(isFirst ? "first" : "single", [below.Part]);
                        return isNeeded
                            ? new(above, g => isFirst ? below.Build(g).First() : below.Build(g).Single(), null)
                            : new(above, null, g => isFirst ? below.Build(g).FirstOrDefault() : below.Build(g).SingleOrDefault());
                }
            }

            private Edge RandomEdge(int depth)
            {
                var isNeeded = Next(2) == 0;
                var key = new EdgeKey(Likes, Pick([.. _ids]), Pick([.. _ids]));
                if (depth == 0 || Next(3) == 0)
                {
                    var part = new Part("one", [], n => $"type |-> \"edge\", key |-> {n.ToKey(key)}, version |-> 0, isNeeded |-> {ToText(isNeeded)}");
                    return isNeeded
                        ? new(part, g => g.Edge<UserLikesUserEdge, User, User>(key.InId, key.OutId), null)
                        : new(part, null, g => g.EdgeOrDefault<UserLikesUserEdge, User, User>(key.InId, key.OutId));
                }

                var below = RandomEdges(depth - 1);
                var isFirst = Next(3) > 0;
                var above = new Part(isFirst ? "first" : "single", [below.Part]);
                return isNeeded
                    ? new(above, g => isFirst ? below.Build(g).First() : below.Build(g).Single(), null)
                    : new(above, null, g => isFirst ? below.Build(g).FirstOrDefault() : below.Build(g).SingleOrDefault());
            }

            // A filter, what it means, and the part of it that the store can do
            private (StringFilter? Filter, Func<string, bool> IsMatch, string Condition) RandomFilter()
            {
                var value = Pick<string>("a", "b", "ab");
                return Next(6) switch
                {
                    0 => (new StringFilter { Eq = value }, v => v == value, $"Equals {value}"),
                    1 => (new StringFilter { BeginsWith = value }, v => v.StartsWith(value, StringComparison.Ordinal), $"StartsWith {value}"),
                    2 => (new StringFilter { BeginsWithAny = [value, "ba"] },
                        v => v.StartsWith(value, StringComparison.Ordinal) || v.StartsWith("ba", StringComparison.Ordinal), $"StartsWith {value},ba"),
                    3 => (new StringFilter { Contains = value }, v => v.Contains(value, StringComparison.Ordinal), ""),
                    _ => (null, _ => true, ""),
                };
            }

            private (INodeFilter? Filter, Fit? Fit, string Condition) RandomNodeFilter(int depth)
            {
                var (filter, isMatch, condition) = RandomFilter();
                var isValueMatch = filter == null ? (Func<IEntity, bool>?)null : e => e is User u && isMatch(u.Username);
                if (depth == 0 || Next(3) > 0)
                {
                    return filter == null && Next(3) > 0 ? (null, null, "") : (new UserFilter { Username = filter }, new Fit(isValueMatch), condition);
                }

                // In the order of the properties, each with the node that the edge goes in from before the one that it goes out to
                (LikesFilter? Filter, ImmutableList<Step> Steps) RandomEnds()
                {
                    var (inFilter, inFit, _) = RandomNodeFilter(depth - 1);
                    var (outFilter, outFit, _) = Next(2) == 0 ? RandomNodeFilter(depth - 1) : (null, null, "");
                    return (new LikesFilter { In = inFilter, Out = outFilter },
                    [
                        .. inFit == null ? [] : new[] { new Step("edges", $"Out/{nameof(User)}/{Likes}//", true, inFit) },
                        .. outFit == null ? [] : new[] { new Step("edges", $"In/{nameof(User)}/{Likes}//", false, outFit) },
                    ]);
                }

                var (likesFilter, steps) = RandomEnds();
                var likedBy = Next(2) == 0 ? RandomEnds() : (null, []);
                return (
                    new UserWithEdgesFilter { Username = filter, Likes = likesFilter, LikedBy = likedBy.Filter },
                    new Fit(isValueMatch, [steps, .. likedBy.Filter == null ? [] : new[] { likedBy.Steps }]),
                    condition);
            }

            private (LikesFilter? Filter, Fit? Fit, string Condition) RandomEdgeFilter()
            {
                if (Next(2) == 0)
                {
                    return (null, null, "");
                }

                var (filter, isMatch, condition) = RandomFilter();
                var (inFilter, inFit, _) = Next(3) == 0 ? RandomNodeFilter(1) : (null, null, "");
                var (outFilter, outFit, _) = Next(3) == 0 ? RandomNodeFilter(1) : (null, null, "");
                ImmutableList<Step> steps =
                [
                    .. inFit == null ? [] : new[] { new Step("end", "", true, inFit) },
                    .. outFit == null ? [] : new[] { new Step("end", "", false, outFit) },
                ];
                return (
                    new LikesFilter { LikesUsername = filter, In = inFilter, Out = outFilter },
                    new Fit(filter == null ? null : e => e is UserLikesUserEdge u && isMatch(u.LikesUsername), steps),
                    // The store cannot look for one of several beginnings of an edge's property
                    condition.Contains(',', StringComparison.Ordinal) || string.IsNullOrEmpty(condition) ? "" : $"LikesUsername {condition}");
            }

            // -----------------------------------------------------------------
            // Running them

            private sealed record Reading(bool Consistent, bool Forward, int Size, int Inner, int Filtered, string? Cursor)
            {
                public ConnectionArguments Page => Forward ? ConnectionArguments.GetFirst(Size, Cursor) : ConnectionArguments.GetLast(Size, Cursor);

                public QueryTree Configure(QueryTree query)
                {
                    return query
                    .WithConsistentRead(Consistent)
                    .WithConnectionArguments(Page)
                    .WithIntermediateConnectionSize(Inner)
                    .WithPreFilteredConnectionSize(Filtered);
                }
            }

            private Reading RandomReading()
            {
                return new(Next(2) == 0, Next(3) > 0, 1 + Next(4), 1 + Next(4), 1 + Next(4), null);
            }

            private void Begin(Part part, Reading r, bool isNeeded)
            {
                Add("Begin", n => $"query |-> {Part.ToText(part, n)}, size |-> {r.Size}, after |-> {n.ToCursor(r.Cursor)}, forward |-> {ToText(r.Forward)}, " +
                    $"inner |-> {r.Inner}, filtered |-> {r.Filtered}, consistent |-> {ToText(r.Consistent)}, isNeeded |-> {ToText(isNeeded)}");
            }

            private async Task PageAsync<T>(Part part, Func<GraphQuery, Reading, Task<Connection<RelayEdge<T>, T>>> getAsync)
                where T : IEntity
            {
                var reading = RandomReading();
                if (part.Op == "zip" && Next(4) > 0)
                {
                    reading = reading with { Forward = true };
                }

                var isPlain = Next(6) == 0;
                reading = isPlain ? reading with { Inner = 25, Filtered = 25 } : reading;
                for (var i = 0; i < 4; i++)
                {
                    Begin(part, reading, false);
                    try
                    {
                        var page = await UseAsync(g => getAsync(g.Graph<TestGraph>(), reading));
                        var info = page.PageInfo;
                        Know(page.Edges.Select(e => (IEntity?)e.Node));
                        Add("Found", n => $"how |-> \"page\", items |-> {ToSequence(page.Edges, e => $"<<{n.ToCursor(e.Cursor)},{n.ToKey(GetKey(e.Node))},{n.ToContent(e.Node)}>>")}, " +
                            $"more |-> {ToText(reading.Forward ? info.HasNextPage : info.HasPreviousPage)}, moreBefore |-> {ToText(reading.Forward ? info.HasPreviousPage : info.HasNextPage)}, " +
                            $"first |-> {n.ToCursor(info.StartCursor)}, last |-> {n.ToCursor(info.EndCursor)}");
                        if (page.Edges.IsEmpty)
                        {
                            return;
                        }

                        reading = reading with { Cursor = info.EndCursor };
                    }
                    catch (Exception ex) when (IsFailure(ex))
                    {
                        Add("NotFound");
                        return;
                    }
                }
            }

            private static bool IsFailure(Exception ex)
            {
                return ex is GraphlessDBOperationException or NodesNotFoundException or EdgesNotFoundException or NotSupportedException;
            }

            private Task PageAsync(Nodes nodes)
            {
                var how = Next(3);
                return Next(8) == 0
                    ? FindAsync(nodes.Part, true, (g, r) => nodes.Build(g).GetEntitiesAsync(r.Consistent, r.Page, s_token))
                    : Next(8) == 0 ? AnyAsync(nodes.Part, (g, r) => nodes.Build(g).AnyAsync(r.Consistent, s_token))
                    : PageAsync(nodes.Part, (g, r) => (how, r.Inner, r.Filtered) switch
                    {
                        (_, 25, 25) => nodes.Build(g).GetAsync(r.Consistent, r.Page, s_token),
                        (0, _, _) => nodes.Build(g).GetAsync(r.Consistent, r.Page, r.Inner, r.Filtered, s_token),
                        _ => nodes.Build(g).GetAsync(r.Configure, s_token),
                    });
            }

            private Task PageAsync(Edges edges)
            {
                return Next(8) == 0
                    ? FindAsync(edges.Part, true, (g, r) => edges.Build(g).GetEntitiesAsync(r.Consistent, r.Page, s_token))
                    : Next(8) == 0 ? AnyAsync(edges.Part, (g, r) => edges.Build(g).AnyAsync(r.Consistent, s_token))
                    : PageAsync(edges.Part, (g, r) => r is { Inner: 25, Filtered: 25 }
                        ? edges.Build(g).GetAsync(r.Consistent, r.Page, s_token)
                        : edges.Build(g).GetAsync(r.Configure, s_token));
            }

            private async Task AnyAsync(Part part, Func<GraphQuery, Reading, Task<bool>> anyAsync)
            {
                var reading = RandomReading() with { Forward = true, Size = 25, Inner = 25, Filtered = 25 };
                Begin(new Part("first", [part]), reading, false);
                try
                {
                    var isAny = await UseAsync(g => anyAsync(g.Graph<TestGraph>(), reading));
                    Add("Found", _ => $"how |-> \"any\", isAny |-> {ToText(isAny)}");
                }
                catch (Exception ex) when (IsFailure(ex))
                {
                    Add("NotFound");
                }
            }

            private async Task FindAsync<T>(Part part, bool isPage, Func<GraphQuery, Reading, Task<ImmutableList<T>>> findAsync, bool isNeeded = false, bool isPlain = true)
                where T : IEntity
            {
                var reading = RandomReading();
                reading = isPlain ? reading with { Inner = 25, Filtered = 25 } : reading;
                reading = isPage ? reading : reading with { Forward = true, Size = 25 };
                Begin(part, reading, isNeeded);
                try
                {
                    var found = await UseAsync(g => findAsync(g.Graph<TestGraph>(), reading));
                    Know(found.Select(e => (IEntity?)e));
                    Add("Found", n => $"how |-> \"items\", items |-> {ToSequence(found, e => $"<<{n.ToKey(GetKey(e))},{n.ToContent(e)}>>")}");
                }
                catch (Exception ex) when (IsFailure(ex))
                {
                    Add("NotFound");
                }
            }

            private static async Task<ImmutableList<T>> ToListAsync<T>(Task<T?> item)
                where T : class
            {
                return await item is { } found ? [found] : [];
            }

            private Task OneAsync(Node node)
            {
                var how = Next(5);
                static QueryTree Inside(QueryTree query, Reading r)
                {
                    return query
                    .WithConsistentRead(r.Consistent).WithIntermediateConnectionSize(r.Inner).WithPreFilteredConnectionSize(r.Filtered);
                }

                return FindAsync(
                    node.Part,
                    false,
                    (g, r) => node.Build != null
                        ? ToListAsync<User>((how switch
                        {
                            0 => node.Build(g).GetAsync(r.Consistent, s_token),
                            1 => new FluentNodeFromRelayNodeQuery<User>(node.Build(g).GraphQueryService, node.Build(g).Query, node.Build(g).Key).GetAsync(r.Consistent, s_token),
                            2 => node.Build(g).GetAsync(r.Consistent, r.Inner, r.Filtered, s_token),
                            _ => node.Build(g).GetAsync(c => Inside(c, r), s_token),
                        })!)
                        : ToListAsync(how switch
                        {
                            0 => node.BuildOrDefault!(g).GetAsync(r.Consistent, s_token),
                            1 => new FluentNodeOrDefaultFromRelayNodeOrDefaultQuery<TestGraph, User>(
                                g.GraphQueryService, node.BuildOrDefault!(g).Query.WithConsistentRead(r.Consistent), "").GetAsync(s_token),
                            2 => node.BuildOrDefault!(g).GetAsync(r.Consistent, r.Inner, r.Filtered, s_token),
                            3 => FromRelay(node.BuildOrDefault!(g)).GetAsync(c => Inside(c, r), s_token),
                            _ => node.BuildOrDefault!(g).GetAsync(c => Inside(c, r), s_token),
                        }),
                    node.Build != null,
                    how < 2);
            }

            private Task OneAsync(Edge edge)
            {
                var how = Next(4);
                static QueryTree Inside(QueryTree query, Reading r)
                {
                    return query
                    .WithConsistentRead(r.Consistent).WithIntermediateConnectionSize(r.Inner).WithPreFilteredConnectionSize(r.Filtered);
                }

                return FindAsync(
                    edge.Part,
                    false,
                    (g, r) =>
                    {
                        if (edge.Build != null)
                        {
                            var query = edge.Build(g);
                            return how switch
                            {
                                0 => ToListAsync<UserLikesUserEdge>(query.GetAsync(r.Consistent, s_token)!),
                                1 => ToListAsync<UserLikesUserEdge>(query.GetAsync(r.Consistent, r.Inner, r.Filtered, s_token)!),
                                2 => ToListAsync<UserLikesUserEdge>(new FluentEdgeFromRelayEdgeQuery<UserLikesUserEdge>(query.GraphQueryService, query.Query, query.Key).GetAsync(c => Inside(c, r), s_token)!),
                                _ => ToListAsync<UserLikesUserEdge>(AsLikesAsync(new FluentEdgeFromRelayEdgeQuery(query.GraphQueryService, query.Query, query.Key).GetAsync(c => Inside(c, r), s_token))),
                            };
                        }

                        var orDefault = edge.BuildOrDefault!(g);
                        return ToListAsync(how switch
                        {
                            0 => orDefault.GetAsync(r.Consistent, s_token),
                            1 => orDefault.GetAsync(r.Consistent, r.Inner, r.Filtered, s_token),
                            2 => orDefault.GetAsync(c => Inside(c, r), s_token),
                            _ => new FluentEdgeOrDefaultFromRelayEdgeOrDefaultQuery<UserLikesUserEdge>(orDefault.GraphQueryService, orDefault.Query, orDefault.Key).GetAsync(c => Inside(c, r), s_token),
                        });
                    },
                    edge.Build != null,
                    how == 0);

                static async Task<UserLikesUserEdge?> AsLikesAsync(Task<IEdge> edge)
                {
                    return (UserLikesUserEdge)await edge;
                }
            }
#pragma warning restore CA5394
        }

        private sealed class Settings : IGraphSettingsService
        {
            public GraphSettings GetGraphSettings()
            {
                return new("t", "g", 2, "byPredicate", "byObject");
            }
        }

        /// <summary>
        /// Records each request to the graph with its answer.
        /// </summary>
        private sealed class Graph(Recording recording, IGraphQueryService graph) : IGraphQueryService
        {
            public Task ClearAsync(CancellationToken cancellationToken)
            {
                return recording.SendAsync("clear", () => graph.ClearAsync(cancellationToken));
            }

            public Task PutAsync(PutRequest request, CancellationToken cancellationToken)
            {
                return recording.SendAsync(recording.Describe(request), () => graph.PutAsync(request, cancellationToken));
            }

            private static string ByKey(Names n, IEnumerable<(object Key, string? Cursor, IEntity? Entity)> items)
            {
                return $"[items |-> {ToSequence(items, i => n.ToItem(i.Cursor, i.Key, i.Entity))}, more |-> FALSE, end |-> <<>>]";
            }

            public Task<TryGetNodesResponse> TryGetNodesAsync(TryGetNodesRequest request, CancellationToken cancellationToken)
            {
                return recording.AskAsync(
                () => graph.TryGetNodesAsync(request, cancellationToken),
                n => $"type |-> \"nodes\", ids |-> {ToSequence(request.Ids, id => $"{n.ToKey(id)}")}, consistent |-> {ToText(request.ConsistentRead)}",
                r => r.Nodes.Select(e => e?.Node),
                (r, n) => ByKey(n, request.Ids.Zip(r.Nodes, (id, e) => ((object)id, e?.Cursor, (IEntity?)e?.Node))));
            }

            public Task<TryGetVersionedNodesResponse> TryGetVersionedNodesAsync(TryGetVersionedNodesRequest request, CancellationToken cancellationToken)
            {
                return recording.AskAsync(
                () => graph.TryGetVersionedNodesAsync(request, cancellationToken),
                n => $"type |-> \"version\", id |-> {n.ToKey(request.Keys.Single().Id)}, version |-> {request.Keys.Single().Version}, consistent |-> {ToText(request.ConsistentRead)}",
                r => r.Nodes.Select(e => e?.Node),
                (r, n) => ByKey(n, request.Keys.Zip(r.Nodes, (k, e) => ((object)k.Id, e?.Cursor, (IEntity?)e?.Node))));
            }

            public Task<TryGetEdgesResponse> TryGetEdgesAsync(TryGetEdgesRequest request, CancellationToken cancellationToken)
            {
                return recording.AskAsync(
                () => graph.TryGetEdgesAsync(request, cancellationToken),
                n => $"type |-> \"edges\", keys |-> {ToSequence(request.Keys, k => $"{n.ToKey(k)}")}, consistent |-> {ToText(request.ConsistentRead)}",
                r => r.Edges.Select(e => e?.Node),
                (r, n) => ByKey(n, request.Keys.Zip(r.Edges, (k, e) => ((object)k, e?.Cursor, (IEntity?)e?.Node))));
            }

            private static string ToPage(Names n, ConnectionArguments page, bool consistent)
            {
                return $"after |-> {n.ToCursor(page.CursorOrDefault())}, size |-> {page.Count()}, forward |-> {ToText(page.First != null)}, consistent |-> {ToText(consistent)}";
            }

            private Task<GetConnectionResponse> ListAsync(Func<Task<GetConnectionResponse>> askAsync, string what, ConnectionArguments page, bool consistent)
            {
                return recording.AskAsync(
                askAsync,
                n => $"type |-> \"list\", what |-> \"{what}\", {ToPage(n, page, consistent)}",
                r => r.Connection.Edges.Select(e => e.Node),
                (r, n) => $"[items |-> {ToSequence(r.Connection.Edges, e => n.ToItem(e.Cursor, e.Node.Id, e.Node))}, {ToRest(n, r.Connection.PageInfo, page)}]");
            }

            private static string ToRest(Names n, PageInfo info, ConnectionArguments page)
            {
                return $"more |-> {ToText(page.First != null ? info.HasNextPage : info.HasPreviousPage)}, end |-> {n.ToCursor(info.EndCursor)}";
            }

            private static OrderDirection ToDirection(bool isDescending)
            {
                return isDescending ? OrderDirection.Desc : OrderDirection.Asc;
            }

            private static string ToOperator(PropertyOperator value)
            {
                return value == PropertyOperator.Equals ? "Equals" : value == PropertyOperator.StartsWith ? "StartsWith" : "?";
            }

            public Task<GetConnectionResponse> GetConnectionByTypeAsync(GetConnectionByTypeRequest request, CancellationToken cancellationToken)
            {
                return ListAsync(
                () => graph.GetConnectionByTypeAsync(request, cancellationToken), request.TypeName, request.ConnectionArguments, request.ConsistentRead);
            }

            public Task<GetConnectionResponse> GetConnectionByTypeAndPropertyNameAsync(GetConnectionByTypeAndPropertyNameRequest request, CancellationToken cancellationToken)
            {
                return ListAsync(
                () => graph.GetConnectionByTypeAndPropertyNameAsync(request, cancellationToken),
                $"{request.TypeName}/{request.PropertyName}/{ToDirection(request.OrderDesc)}/", request.ConnectionArguments, request.ConsistentRead);
            }

            public Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValueAsync(GetConnectionByTypePropertyNameAndValueRequest request, CancellationToken cancellationToken)
            {
                return ListAsync(
                () => graph.GetConnectionByTypePropertyNameAndValueAsync(request, cancellationToken),
                $"{request.TypeName}/{request.PropertyName}/{ToDirection(request.OrderDesc)}/{ToOperator(request.PropertyOperator)} {request.PropertyValue}",
                request.ConnectionArguments, request.ConsistentRead);
            }

            public Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValuesAsync(GetConnectionByTypePropertyNameAndValuesRequest request, CancellationToken cancellationToken)
            {
                return ListAsync(
                () => graph.GetConnectionByTypePropertyNameAndValuesAsync(request, cancellationToken),
                $"{request.TypeName}/{request.PropertyName}/{ToDirection(request.OrderDesc)}/{ToOperator(request.PropertyOperator)} {string.Join(",", request.PropertyValues)}",
                request.ConnectionArguments, request.ConsistentRead);
            }

            private Task<ToEdgeQueryResponse> KeysAsync(string direction, Func<ToEdgeQueryRequest, CancellationToken, Task<ToEdgeQueryResponse>> askAsync, ToEdgeQueryRequest request, CancellationToken cancellationToken)
            {
                var order = request.OrderBy == null ? "" : $"{request.OrderBy.PropertyName} {request.OrderBy.Direction}";
                var filter = request.FilterBy == null ? "" : $"{request.FilterBy.PropertyName} {ToOperator(request.FilterBy.PropertyOperator)} {request.FilterBy.PropertyValue}";
                var page = request.ConnectionArguments!;
                return recording.AskAsync(
                    () => askAsync(request, cancellationToken),
                    n => $"type |-> \"keys\", what |-> \"{direction}/{request.NodeTypeName}/{request.EdgeTypeName}/{order}/{filter}\", " +
                        $"nodes |-> {ToSequence(request.NodeConnection.Edges, e => $"<<{n.ToCursor(e.Cursor)},{n.ToKey(e.Node.Id)}>>")}, {ToPage(n, page, request.ConsistentRead)}",
                    _ => [],
                    (r, n) => $"[items |-> {ToSequence(r.Connection.Edges, e => $"[cur |-> {n.ToCursor(e.Cursor)}, key |-> {n.ToKey(e.Node)}, val |-> 1]")}, {ToRest(n, r.Connection.PageInfo, page)}]");
            }

            public Task<ToEdgeQueryResponse> GetInToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
            {
                return KeysAsync("In", graph.GetInToEdgeConnectionAsync, request, cancellationToken);
            }

            public Task<ToEdgeQueryResponse> GetOutToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
            {
                return KeysAsync("Out", graph.GetOutToEdgeConnectionAsync, request, cancellationToken);
            }

            public Task<ToEdgeQueryResponse> GetInAndOutToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
            {
                return KeysAsync("InAndOut", graph.GetInAndOutToEdgeConnectionAsync, request, cancellationToken);
            }
        }

        /// <summary>
        /// Records housekeeping, which goes to the store and not to the graph.
        /// </summary>
#pragma warning disable CA1852 // DispatchProxy generates a subclass at run time
        private class Store : DispatchProxy
#pragma warning restore CA1852
        {
            private Recording _recording = null!;
            private IRDFTripleStore _store = null!;

            public static IRDFTripleStore Create(Recording recording, IRDFTripleStore store)
            {
                var proxy = Create<IRDFTripleStore, Store>();
                (((Store)(object)proxy)._recording, ((Store)(object)proxy)._store) = (recording, store);
                return proxy;
            }

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                return targetMethod!.Name == nameof(IRDFTripleStore.RunHouseKeepingAsync)
                    ? _recording.SendAsync("housekeeping", () => _store.RunHouseKeepingAsync((CancellationToken)args![0]!))
                    : targetMethod.Invoke(_store, args);
            }
        }
    }
}
