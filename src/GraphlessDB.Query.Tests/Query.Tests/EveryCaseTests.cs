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
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Reflection;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Query.Services;
using GraphlessDB.Storage;
using GraphlessDB.Tests;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Tests
{
    /// <summary>
    /// Covers every case of the files that LEDGER.csv has as Tested, which make no requests.
    /// </summary>
    [TestClass]
    [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "The tests are not trimmed.")]
    [UnconditionalSuppressMessage("Trimming", "IL2070", Justification = "The tests are not trimmed.")]
    [UnconditionalSuppressMessage("Trimming", "IL2072", Justification = "The tests are not trimmed.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "The tests are not trimmed.")]
    public sealed class EveryCaseTests
    {
        private static readonly DateTime s_now = new(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        private static readonly User s_ann = new("ann", VersionDetail.New, s_now, s_now, DateTime.MinValue, "Ann");
        private static readonly User s_bob = new("bob", VersionDetail.New, s_now, s_now, DateTime.MinValue, "Bob");
        private static readonly UserLikesUserEdge s_likes = new(s_now, s_now, DateTime.MinValue, "ann", "bob", "Ann", "Bob");

        // Every kind of query that there is, so that a new one must be dealt with too
        private static ImmutableList<GraphQueryNode> EveryQuery()
        {
            return [.. typeof(GraphQuery)
                .Assembly
                .GetTypes()
                .Where(type => type.IsSubclassOf(typeof(GraphQuery)) && !type.IsAbstract)
                .OrderBy(type => type.Name, StringComparer.Ordinal)
                .Select(type => type.GetConstructors(BindingFlags.Public | BindingFlags.Instance).Single(c => c.GetParameters().Length > 0))
                .Select(constructor => new GraphQueryNode((GraphQuery)constructor.Invoke([.. constructor.GetParameters().Select(Value)])))];

            static object? Value(ParameterInfo parameter)
            {
                return parameter.ParameterType == typeof(string) ? parameter.Name
                    : parameter.ParameterType == typeof(int) ? 7
                    : parameter.ParameterType == typeof(bool) ? false
                    : parameter.ParameterType == typeof(ConnectionArguments) ? ConnectionArguments.GetLast(3, "before")
                    : parameter.ParameterType == typeof(INode) ? s_ann
                    : parameter.ParameterType == typeof(ImmutableTree<string, GraphQueryNode>) ? ImmutableTree<string, GraphQueryNode>.Empty
                    : null;
            }
        }

        // What each property of a query is, in order, with one of them changed
        private static string Show(GraphQueryNode node, string? changed = null, object? value = null)
        {
            var properties = node.Query.GetType().GetProperties().OrderBy(p => p.Name, StringComparer.Ordinal);
            return node.Query.GetType().Name + string.Concat(properties.Select(p => $" {p.Name}={ShowValue(p.Name == changed ? value : p.GetValue(node.Query))}"));
        }

        private static object? ShowValue(object? value)
        {
            return value is ConnectionArguments page ? $"({page.First},{page.After},{page.Last},{page.Before})" : value;
        }

        [TestMethod]
        public void EveryKindOfQueryIsChangedOnlyAsAsked()
        {
            string[] edgeQueries =
            [
                "EdgeByIdQuery", "EdgeOrDefaultByIdQuery", "FirstEdgeQuery", "FirstOrDefaultEdgeQuery", "SingleEdgeQuery", "SingleOrDefaultEdgeQuery",
                "InToEdgeConnectionQuery", "InToAllEdgeConnectionQuery", "OutToEdgeConnectionQuery", "OutToAllEdgeConnectionQuery",
                "InAndOutToEdgeConnectionQuery", "WhereEdgeConnectionQuery",
            ];
            var queries = EveryQuery();
            Assert.AreEqual(29, queries.Count);
            CollectionAssert.IsSubsetOf(edgeQueries, queries.Select(q => q.Query.GetType().Name).ToList());
            foreach (var node in queries)
            {
                var type = node.Query.GetType();
                var hasPage = type.GetProperty("Page") != null;
                Assert.AreEqual(hasPage, node.SupportsConnectionArguments(), type.Name);
                Assert.AreEqual(hasPage || type.IsSubclassOf(typeof(FromEdgeConnectionQuery)), node.IsConnection(), type.Name);
                Assert.AreEqual(edgeQueries.Contains(type.Name), node.IsEdgeQuery(), type.Name);

                var page = ConnectionArguments.GetFirst(4, "after");
                Expect(() => node.WithCursor("next"), "Page", ConnectionArguments.GetLast(3, "next"));
                Expect(() => node.WithConnectionSize(9), "Page", ConnectionArguments.GetLast(9, "before"));
                Expect(() => node.WithConnectionArguments(page), "Page", page);
                Expect(() => node.WithPreFilteredConnectionSize(9), "PreFilteredPageSize", 9);
                if (hasPage)
                {
                    Assert.AreEqual("(,,3,before)", ShowValue(node.GetConnectionArguments()));
                }
                else
                {
                    Assert.ThrowsException<NotSupportedException>(node.GetConnectionArguments, type.Name);
                }

                if (type == typeof(PutQuery))
                {
                    Assert.ThrowsException<NotSupportedException>(() => node.WithConsistentRead(true));
                }
                else
                {
                    Assert.AreEqual(Show(node, "ConsistentRead", true), Show(node.WithConsistentRead(true)));
                    Assert.AreEqual(Show(node), Show(node.WithConsistentRead(true).WithConsistentRead(false)));
                }

                void Expect(Func<GraphQueryNode> change, string property, object value)
                {
                    if (hasPage)
                    {
                        Assert.AreEqual(Show(node, property, value), Show(change()));
                    }
                    else
                    {
                        Assert.ThrowsException<NotSupportedException>(change, type.Name);
                    }
                }
            }
        }

        private static GraphQueryNode Nodes(ConnectionArguments? page = null)
        {
            return new GraphQueryNode(new NodeConnectionQuery("User", null, null, page ?? ConnectionArguments.Default, 7, false, null));
        }

        [TestMethod]
        public void EveryPartOfAQueryIsChangedOnlyAsAsked()
        {
            var single = new GraphQueryNode(new NodeByIdQuery("id", false, null));
            var first = new GraphQueryNode(new FirstNodeQuery(null));
            var edges = new GraphQueryNode(new InToAllEdgeConnectionQuery("User", null, null, ConnectionArguments.Default, 7, false, null));
            var none = ImmutableTree<string, GraphQueryNode>.Empty.AddNode("a", first).AddChildNode("a", "b", single);

            // The connection that a page is for is the first one from the root, by way of the first child
            var tree = none.AddChildNode("a", "c", edges).AddChildNode("c", "d", Nodes()).AddChildNode("a", "e", Nodes());
            Assert.IsFalse(none.TryGetRootConnectionArgumentsKey(out _));
            Assert.IsTrue(tree.TryGetRootConnectionArgumentsKey(out var key));
            Assert.AreEqual("c", key);
            Assert.AreEqual("c", string.Concat(tree.Nodes.ByKey.Keys.Where(tree.IsRootConnectionArgumentsKey)));
            Assert.IsFalse(none.IsRootConnectionArgumentsKey("a") || none.IsRootConnectionArgumentsKey(string.Empty) || none.IsRootConnectionArgumentsKey("b"));

            var page = ConnectionArguments.GetFirst(4, "after");
            Expect(tree.WithConsistentRead(true), "abcde", node => node.WithConsistentRead(true));
            Expect(tree.WithIntermediateConnectionSize(9), "de", node => node.WithConnectionSize(9));
            Expect(tree.WithPreFilteredConnectionSize(9), "cde", node => node.WithPreFilteredConnectionSize(9));
            Expect(tree.WithConnectionArguments(page), "c", node => node.WithConnectionArguments(page));
            Assert.AreSame(none, none.WithConnectionArguments(page));

            Assert.IsFalse(tree.HasCursor() || none.HasCursor());
            Assert.IsTrue(tree.SetNode("e", Nodes(page)).HasCursor());

            void Expect(ImmutableTree<string, GraphQueryNode> changed, string keys, Func<GraphQueryNode, GraphQueryNode> change)
            {
                Assert.AreEqual(tree.Edges, changed.Edges);
                foreach (var (key, node) in tree.Nodes.ByKey)
                {
                    Assert.AreEqual(Show(keys.Contains(key, StringComparison.Ordinal) ? change(node) : node), Show(changed.GetNode(key)), key);
                }
            }
        }

        private static GraphResult[] EveryResult()
        {
            var user = new RelayEdge<INode>("cursor", s_ann);
            var likes = new RelayEdge<IEdge>("cursor", s_likes);
            return
            [
                new NodeResult(null, "cursor", false, false, user),
                new NodeResult(null, "cursor", false, false, null),
                new EdgeResult(null, "cursor", false, false, likes),
                new EdgeResult(null, "cursor", false, false, null),
                new NodeConnectionResult(null, "cursor", false, false, new Connection<RelayEdge<INode>, INode>([user], new PageInfo(true, false, "start", "end"))),
                new EdgeConnectionResult(null, "cursor", false, false, new Connection<RelayEdge<IEdge>, IEdge>([likes], new PageInfo(true, false, "start", "end"))),
                new OtherResult(),
            ];
        }

        private sealed record OtherResult() : GraphResult(null, "cursor", false, false);

        private static string Try<T>(Func<T> read)
        {
            try
            {
                return read() switch
                {
                    null => "none",
                    PageInfo page => page.EndCursor,
                    Connection<RelayEdge<User>, User> connection => Join(connection.Edges.Select(e => e.Node.Id), connection.PageInfo),
                    Connection<RelayEdge<UserLikesUserEdge>, UserLikesUserEdge> connection => Join(connection.Edges.Select(e => e.Node.OutId), connection.PageInfo),
                    RelayEdge<User> edge => $"{edge.Cursor} {edge.Node.Id}",
                    RelayEdge<UserLikesUserEdge> edge => $"{edge.Cursor} {edge.Node.OutId}",
                    var value => value.ToString()!,
                };
            }
            catch (Exception e) when (e is NotSupportedException or GraphlessDBOperationException)
            {
                return e is NotSupportedException ? "-" : "missing";
            }

            static string Join(IEnumerable<string> ids, PageInfo page)
            {
                return $"[{string.Concat(ids)}] {page.HasNextPage} {page.EndCursor}";
            }
        }

        [TestMethod]
        public void EveryKindOfResultIsReadOrRefused()
        {
            Expect(r => r.IsConnection(), "False", "False", "False", "False", "True", "True", "-");
            Expect(r => r.GetConnection<User>(), "[ann] False cursor", "[] False ", "-", "-", "[ann] True end", "-", "-");
            Expect(r => r.GetEdgeConnection<UserLikesUserEdge>(), "-", "-", "[bob] False cursor", "[] False ", "-", "[bob] True end", "-");
            Expect(r => r.GetPageInfo(), "-", "-", "-", "-", "end", "end", "-");
            Expect(r => r.TryGetRelayEdge<User>(), "cursor ann", "none", "-", "-", "-", "-", "-");
            Expect(r => r.TryGetRelayEdgeEdge<UserLikesUserEdge>(), "-", "-", "cursor bob", "none", "-", "-", "-");
            Expect(r => r.GetRelayEdge<User>(), "cursor ann", "missing", "-", "-", "-", "-", "-");
            Expect(r => r.GetRelayEdgeEdge<UserLikesUserEdge>(), "-", "-", "cursor bob", "missing", "-", "-", "-");

            static void Expect<T>(Func<GraphResult, T> read, params string[] expected)
            {
                CollectionAssert.AreEqual(expected, EveryResult().Select(r => Try(() => read(r))).ToArray(), string.Join(", ", EveryResult().Select(r => Try(() => read(r)))));
            }

            var connection = (NodeConnectionResult)EveryResult()[4];
            Assert.AreSame(connection, connection.EnsureValid());
            Assert.ThrowsException<GraphlessDBOperationException>(() => (connection with { Cursor = "" }).EnsureValid());
            Assert.ThrowsException<GraphlessDBOperationException>(() => (connection with { ChildCursor = "" }).EnsureValid());
        }

        [TestMethod]
        public void EveryResultOfAQueryIsFoundByItsKey()
        {
            var results = EveryResult();
            var tree = ImmutableTree<string, GraphQueryNode>.Empty.AddNode("a", Nodes()).AddChildNode("a", "b", Nodes()).AddChildNode("b", "c", Nodes()).AddChildNode("a", "d", Nodes());
            var none = new GraphExecutionContext(new EmptyGraphQueryExecutionService(), tree, []);
            var context = none.SetResult("a", results[4]).SetResult("b", results[1]).SetResult("c", results[1]).SetResult("c", results[0]);
            Assert.AreEqual(3, context.ResultItems.Count);

            Assert.AreSame(results[4], context.GetRootResult<NodeConnectionResult>());
            Assert.AreSame(results[4], context.TryGetRootResult<NodeConnectionResult>());
            Assert.IsNull(none.TryGetRootResult<GraphResult>());
            Assert.ThrowsException<GraphlessDBOperationException>(none.GetRootResult<GraphResult>);

            Assert.AreSame(results[1], context.TryGetParentResult<NodeResult>("c"));
            Assert.AreSame(results[1], context.GetParentResult<NodeResult>("c"));
            Assert.IsNull(context.TryGetParentResult<GraphResult>("a"));
            Assert.ThrowsException<InvalidOperationException>(() => context.GetParentResult<GraphResult>("a"));

            Assert.AreSame(results[0], context.GetResult<NodeResult>("c"));
            Assert.AreSame(results[0], context.TryGetResult<NodeResult>("c"));
            Assert.IsNull(context.TryGetResult<GraphResult>("d"));
            Assert.ThrowsException<KeyNotFoundException>(() => context.GetResult<GraphResult>("d"));

            CollectionAssert.AreEqual(new[] { results[0] }, context.GetChildResults("b"));
            Assert.ThrowsException<KeyNotFoundException>(() => context.GetChildResults("a"));
            CollectionAssert.AreEqual(new[] { results[1], null }, context.TryGetChildResults("a"));
            Assert.AreSame(results[0], context.GetSingleChildResult<NodeResult>("b"));
            Assert.ThrowsException<InvalidOperationException>(() => context.GetSingleChildResult<NodeResult>("c"));
            Assert.AreSame(results[0], context.TryGetSingleChildResult<NodeResult>("b"));
            Assert.IsNull(context.TryGetSingleChildResult<NodeResult>("c"));
            Assert.ThrowsException<InvalidOperationException>(() => context.TryGetSingleChildResult<NodeResult>("a"));

            Assert.AreSame(tree.GetNode("b").Query, context.GetQuery<NodeConnectionQuery>("b"));
            Assert.AreSame(tree.GetNode("c").Query, context.GetSingleChildQuery("b"));
            foreach (var (wanted, expected) in new[] { ("a", "a"), ("cd", "c"), ("d", "d"), ("x", null) })
            {
                Assert.AreEqual(expected != null, context.TryFindResult(wanted.Contains, out var found));
                Assert.AreEqual(expected ?? string.Empty, found);
            }
        }

        [TestMethod]
        public void EveryFilterMatchesWhatItSays()
        {
            // Each filter, and which of these it matches
            string?[] texts = [null, "", "a", "ab", "b", "B"];
            var strings = new (StringFilter Filter, string Matches)[]
            {
                (new(), "012345"), (new() { Eq = "a" }, "2"), (new() { Eq = "" }, "1"), (new() { Ne = "a" }, "01345"),
                (new() { Le = "ab" }, "01235"), (new() { Lt = "ab" }, "0125"), (new() { Ge = "ab" }, "34"), (new() { Gt = "ab" }, "4"),
                (new() { Contains = "b" }, "034"), (new() { NotContains = "b" }, "0125"), (new() { BeginsWith = "a" }, "023"),
                (new() { BeginsWithAny = ["ab", "b"] }, "034"), (new() { BeginsWithAny = [] }, "0"), (new() { In = ["a", "b"] }, "24"), (new() { In = [] }, ""),
                (new() { Ge = "a", Lt = "b" }, "23"), (new() { Ge = "a", Ne = "a", In = ["a", "ab"] }, "3"),
            };
            foreach (var (filter, matches) in strings)
            {
                Assert.AreEqual(matches, string.Concat(texts.Select((text, i) => filter.IsMatch(text) ? $"{i}" : "")));
            }

            Assert.ThrowsException<NotSupportedException>(() => new StringFilter { Between = new StringRange("a", "b") }.IsMatch("a"));

            var ids = new (IdFilter Filter, string Matches)[]
            {
                (new(), "abc"), (new() { Eq = "a" }, "a"), (new() { Ne = "a" }, "bc"), (new() { In = ["a", "c"] }, "ac"), (new() { In = [] }, ""), (new() { Ne = "a", In = ["a", "b"] }, "b"),
            };
            foreach (var (filter, matches) in ids)
            {
                Assert.AreEqual(matches, string.Concat("abc".Where(id => filter.IsMatch($"{id}"))));
            }

            Assert.IsTrue(new IdFilter().IsMatch(null!));
            var times = new (DateTimeFilter Filter, string Matches)[]
            {
                (new(), "123"), (new() { Eq = s_now.AddTicks(2) }, "2"), (new() { Le = s_now.AddTicks(2) }, "12"), (new() { Lt = s_now.AddTicks(2) }, "1"),
                (new() { Ge = s_now.AddTicks(2) }, "23"), (new() { Gt = s_now.AddTicks(2) }, "3"), (new() { Ge = s_now.AddTicks(2), Lt = s_now.AddTicks(3) }, "2"),
            };
            foreach (var (filter, matches) in times)
            {
                Assert.AreEqual(matches, string.Concat(Enumerable.Range(1, 3).Where(i => filter.IsMatch(s_now.AddTicks(i)))));
            }

            var days = new (EnumFilter<DayOfWeek> Filter, string Matches)[]
            {
                (new(), "-012"), (new() { Eq = DayOfWeek.Monday }, "1"), (new() { In = [0, DayOfWeek.Tuesday] }, "02"), (new() { Eq = DayOfWeek.Monday, In = [DayOfWeek.Tuesday] }, ""),
            };
            foreach (var (filter, matches) in days)
            {
                Assert.AreEqual(matches, string.Concat(new int?[] { null, 0, 1, 2 }.Where(day => filter.IsMatch((DayOfWeek?)day)).Select(day => day?.ToString(CultureInfo.InvariantCulture) ?? "-")));
            }
        }

        [TestMethod]
        public void EveryPartOfAStringFilterIsMadeLowerCase()
        {
            Assert.IsNull(StringFilterExtensions.ToLowerCase(null!));
            foreach (var property in typeof(StringFilter).GetProperties())
            {
                var (upper, lower) = property.PropertyType == typeof(string) ? ((object)"AbÉ", (object)"abé")
                    : property.PropertyType == typeof(StringRange) ? (new StringRange("A", null), new StringRange("a", null))
                    : (new[] { "A", "b" }, new[] { "a", "b" });
                var filter = new StringFilter();
                property.SetValue(filter, upper);
                var result = filter.ToLowerCase()!;
                foreach (var other in typeof(StringFilter).GetProperties())
                {
                    var (expected, actual) = (other == property ? lower : null, other.GetValue(result));
                    Assert.IsTrue(expected is string[] texts ? texts.SequenceEqual((string[])actual!) : Equals(expected, actual), $"{property.Name} {other.Name}");
                }
            }

            Assert.AreEqual(new StringRange(null, "b"), new StringFilter { Between = new(null, "B") }.ToLowerCase()!.Between);
        }

        private sealed record Sample(string? Id, string? Name, DateTime? At, DayOfWeek? Day, int Count);

        [TestMethod]
        public void EveryKindOfValueIsFilteredByItsProperty()
        {
            var sample = new Sample("id", "name", s_now, DayOfWeek.Friday, 1);
            var empty = new Sample(null, null, null, null, 0);
            var filters = new (string Name, IValueFilter Matching, IValueFilter Other)[]
            {
                ("Id", new IdFilter { Eq = "id" }, new IdFilter { Ne = "id" }),
                ("Name", new StringFilter { Eq = "name" }, new StringFilter { Ne = "name" }),
                ("At", new DateTimeFilter { Eq = s_now }, new DateTimeFilter { Lt = s_now }),
                ("Day", new EnumFilter { Eq = DayOfWeek.Friday }, new EnumFilter { Eq = DayOfWeek.Monday }),
            };
            foreach (var (name, matching, other) in filters)
            {
                Assert.IsTrue(new ValueFilterItem(name, matching).IsMatch(sample, typeof(Sample)), name);
                Assert.IsFalse(new ValueFilterItem(name, other).IsMatch(sample, typeof(Sample)), name);
                Assert.IsFalse(new ValueFilterItem(name, matching).IsMatch(empty, typeof(Sample)) || new ValueFilterItem(name, other).IsMatch(empty, typeof(Sample)), name);
            }

            var isAnn = new ValueFilterItem("Id", new IdFilter { Eq = "ann" });
            Assert.AreEqual((true, false), (isAnn.IsMatch(s_ann), isAnn.IsMatch(s_bob)));
            Assert.IsTrue(new ValueFilterItem("InId", new IdFilter { Eq = "ann" }).IsMatch(s_likes));
            Assert.IsFalse(new ValueFilterItem("OutId", new IdFilter { Eq = "ann" }).IsMatch(s_likes));

            Assert.ThrowsException<GraphlessDBOperationException>(() => new ValueFilterItem("Missing", new IdFilter()).IsMatch(sample, typeof(Sample)));
            Assert.ThrowsException<NotSupportedException>(() => new ValueFilterItem("Count", new IntFilter()).IsMatch(sample, typeof(Sample)));
            Assert.ThrowsException<NotSupportedException>(() => new ValueFilterItem("Name", new DateTimeFilter()).IsMatch(sample, typeof(Sample)));

            Assert.AreEqual((null, false), (QueryStart.Beginning.Cursor, QueryStart.Beginning.IsAt));
            Assert.AreEqual((QueryStart.Beginning, QueryStart.Beginning), (QueryStart.After(null), QueryStart.At(null)));
            Assert.AreEqual((new QueryStart("a", false), new QueryStart("a", true)), (QueryStart.After("a"), QueryStart.At("a")));
        }

        private sealed class UserFilter : INodeFilter
        {
            public DateTimeFilter? CreatedAt { get; set; }
        }

        private sealed class UserOrder : INodeOrder
        {
            public OrderDirection? CreatedAt { get; set; }
        }

        [TestMethod]
        public void EveryWayToStartAQueryAddsIt()
        {
            var service = new EmptyGraphQueryExecutionService();
            var graph = new FluentGraphQuery<TestGraph>(service, ImmutableTree<string, GraphQueryNode>.Empty, string.Empty);
            var (filter, order) = (new UserFilter(), new UserOrder());

            Expect(graph.Node("id", "tag"), new NodeByIdQuery("id", false, "tag"));
            Expect(graph.Node<User>("id", "tag"), new NodeByIdQuery("id", false, "tag"));
            Expect(graph.Node(s_ann, "tag"), new NodeByNodeQuery(s_ann, false, "tag"));
            Expect(graph.NodeOrDefault("id", "tag"), new NodeOrDefaultByIdQuery("id", false, "tag"));
            Expect(graph.NodeOrDefault<User>("id", "tag"), new NodeOrDefaultByIdQuery("id", false, "tag"));
            Expect(graph.NodeVersion(s_ann, 3, "tag"), new NodeVersionByIdQuery("ann", 3, false, "tag"));
            Expect(graph.NodeVersion<User>("id", 3, "tag"), new NodeVersionByIdQuery("id", 3, false, "tag"));
            Expect(graph.NodeVersion("id", 3, "tag"), new NodeVersionByIdQuery("id", 3, false, "tag"));
            Expect(graph.Nodes<User>(), new NodeConnectionQuery("User", null, null, ConnectionArguments.Default, 25, false, null));
            Expect(
                graph.Nodes<User>(c => c with { Filter = filter, Order = order, PageSize = 3, Tag = "tag" }),
                new NodeConnectionQuery("User", filter, order, ConnectionArguments.Default, 3, false, "tag"));
            Expect(graph.Nodes<User, UserFilter, UserOrder>(), new NodeConnectionQuery("User", null, null, ConnectionArguments.Default, 25, false, null));
            Expect(
                graph.Nodes<User, UserFilter, UserOrder>(c => c with { Filter = filter, Order = order, Tag = "tag" }),
                new NodeConnectionQuery("User", filter, order, ConnectionArguments.Default, 25, false, "tag"));
            Expect(graph.Edge<UserLikesUserEdge, User, User>(s_likes, "tag"), new EdgeByIdQuery("UserLikesUserEdge", "ann", "bob", false, "tag"));
            Expect(graph.Edge<UserLikesUserEdge, User, User>("in", "out"), new EdgeByIdQuery("UserLikesUserEdge", "in", "out", false, null));
            Expect(graph.Edge<UserLikesUserEdge, User, User>("in", "out", c => c with { Tag = "tag" }), new EdgeByIdQuery("UserLikesUserEdge", "in", "out", false, "tag"));
            Expect(graph.EdgeOrDefault<UserLikesUserEdge, User, User>("in", "out"), new EdgeOrDefaultByIdQuery("UserLikesUserEdge", "in", "out", false, null));
            Expect(graph.EdgeOrDefault<UserLikesUserEdge, User, User>("in", "out", c => c with { Tag = "tag" }), new EdgeOrDefaultByIdQuery("UserLikesUserEdge", "in", "out", false, "tag"));

            var put = PutQuery.Empty with { WithoutNodeEdgeChecks = true };
            Assert.AreEqual(new FluentPut(service, put), graph.Put(put));
            foreach (var (actual, expected) in new[] { (graph.Put(s_ann), new IEntity[] { s_ann }), (graph.Put(s_ann, s_likes), [s_ann, s_likes]), (graph.Put(ImmutableList.Create(s_ann, s_bob)), [s_ann, s_bob]) })
            {
                CollectionAssert.AreEqual(expected, actual.Query.PutEntities);
                Assert.AreEqual(PutQuery.Empty with { PutEntities = actual.Query.PutEntities }, actual.Query);
                Assert.AreSame(service, actual.GraphQueryService);
            }

            Assert.AreSame(service, graph.Clear().GraphQueryService);

            void Expect(IFluentQuery actual, GraphQuery expected)
            {
                Assert.AreSame(service, actual.GraphQueryService);
                Assert.AreEqual(Show(new GraphQueryNode(expected)), Show(actual.Query.GetRootNode()));
                Assert.AreEqual(actual.Query.GetRootKey(), actual.Key);
            }
        }
    }
}
