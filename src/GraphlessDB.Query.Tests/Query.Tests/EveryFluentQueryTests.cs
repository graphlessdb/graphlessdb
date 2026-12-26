/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Query.Services;
using GraphlessDB.Tests;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Tests
{
    /// <summary>
    /// Which query each method adds, with its default options and with others.
    /// </summary>
    [TestClass]
    public sealed class EveryFluentQueryTests
    {
        private const string Like = nameof(UserLikesUserEdge);
        private static readonly UserLikesUserEdgeFilter s_edgeFilter = new();
        private static readonly UserLikesUserEdgeOrder s_edgeOrder = new();
        private static readonly UserFilter s_nodeFilter = new();
        private static readonly ConnectionArguments s_page = ConnectionArguments.Default;

        private static FluentGraphQuery<TestGraph> Graph => new(new EmptyGraphQueryExecutionService(), ImmutableTree<string, GraphQueryNode>.Empty, string.Empty);

        private static FluentNodeConnectionQuery<TestGraph, User> Users => Graph.Nodes<User>();

        private static FluentEdgeConnectionQuery<TestGraph, UserLikesUserEdge, User, User> Edges => Users.InToEdges<UserLikesUserEdge, User>();

        private static EdgeConnectionOptions Edge(EdgeConnectionOptions options)
        {
            return options with { Filter = s_edgeFilter, Order = s_edgeOrder, PageSize = 3, Tag = "t" };
        }

        private static EdgeConnectionOptions<UserLikesUserEdgeFilter, UserLikesUserEdgeOrder> TypedEdge(EdgeConnectionOptions<UserLikesUserEdgeFilter, UserLikesUserEdgeOrder> options)
        {
            return options with { Filter = s_edgeFilter, Order = s_edgeOrder, PageSize = 3, Tag = "t" };
        }

        private static ToEdgeConnectionOptions ToEdge(ToEdgeConnectionOptions options)
        {
            return options with { Filter = s_edgeFilter, Order = s_edgeOrder, PageSize = 3, Tag = "t" };
        }

        // The query that was added must be the root, and what it was added to must be below it
        private static void Check(GraphQuery expected, IFluentQuery actual, IFluentQuery? child = null, int childCount = 1)
        {
            Assert.AreEqual(actual.Key, actual.Query.GetRootKey());
            Assert.AreEqual(Show(expected), Show(actual.Query.GetNode(actual.Key).Query));
            var children = actual.Query.GetChildNodes(actual.Key);
            Assert.AreEqual(child == null ? 0 : childCount, children.Count);
            if (child != null)
            {
                Assert.AreEqual(Show(child.Query.GetNode(child.Key).Query), Show(children[0].Query));
            }
        }

        [UnconditionalSuppressMessage("ReflectionAnalysis", "IL2075:DynamicallyAccessedMembersAttribute")]
        private static string Show(GraphQuery query)
        {
            return $"{query.GetType().Name}({string.Join(", ", query.GetType().GetProperties().OrderBy(p => p.Name).Select(p => (p.Name, Value: p.GetValue(query))).Select(p => $"{p.Name}={p.Value switch
            {
                ConnectionArguments page => $"first {page.First} after {page.After} last {page.Last} before {page.Before}",
                Delegate => "a function",
                ImmutableTree<string, GraphQueryNode> tree => string.Join(" ", tree.Nodes.ByKey.Values.Select(n => n.Query.GetType().Name).OrderBy(n => n)),
                _ => p.Value,
            }}"))})";
        }

        // With the default options, and with others
        private static void CheckEdges<TOptions>(
            IFluentQuery source,
            Func<Func<TOptions, TOptions>?, IFluentQuery> add,
            Func<TOptions, TOptions> configure,
            Func<IEdgeFilter?, IEdgeOrder?, int, string?, GraphQuery> expected)
        {
            Check(expected(null, null, 25, null), add(null), source);
            Check(expected(s_edgeFilter, s_edgeOrder, 3, "t"), add(configure), source);
        }

        [TestMethod]
        public void EdgesOfNodesAreAdded()
        {
            GraphQuery In(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new InToEdgeConnectionQuery(Like, nameof(User), nameof(User), filter, order, s_page, size, false, tag);
            }

            GraphQuery InCars(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new InToEdgeConnectionQuery(nameof(UserOwnsCarEdge), nameof(User), nameof(Car), filter, order, s_page, size, false, tag);
            }

            GraphQuery Out(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new OutToEdgeConnectionQuery(Like, nameof(User), nameof(User), filter, order, s_page, size, false, tag);
            }

            GraphQuery OutOwners(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new OutToEdgeConnectionQuery(nameof(UserOwnsCarEdge), nameof(User), nameof(Car), filter, order, s_page, size, false, tag);
            }

            GraphQuery InAndOut(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new InAndOutToEdgeConnectionQuery(Like, nameof(User), filter, order, s_page, size, false, tag);
            }

            GraphQuery InAll(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new InToAllEdgeConnectionQuery(nameof(User), filter, order, s_page, size, false, tag);
            }

            GraphQuery OutAll(IEdgeFilter? filter, IEdgeOrder? order, int size, string? tag)
            {
                return new OutToAllEdgeConnectionQuery(nameof(User), filter, order, s_page, size, false, tag);
            }

            var users = Users;
            CheckEdges<ToEdgeConnectionOptions>(users, users.InToEdges<UserLikesUserEdge, User>, ToEdge, In);
            CheckEdges<ToEdgeConnectionOptions>(users, users.InToEdges<UserOwnsCarEdge, Car>, ToEdge, InCars);
            CheckEdges<ToEdgeConnectionOptions>(users, users.OutToEdges<UserLikesUserEdge, User>, ToEdge, Out);
            CheckEdges<ToEdgeConnectionOptions>(users, users.InAndOutToEdges<UserLikesUserEdge>, ToEdge, InAndOut);
            var cars = Graph.Nodes<Car>();
            CheckEdges<ToEdgeConnectionOptions>(cars, cars.OutToEdges<UserOwnsCarEdge, User>, ToEdge, OutOwners);

            var user = Graph.Node<User>("1");
            CheckEdges<EdgeConnectionOptions>(user, user.InToEdges<UserLikesUserEdge, User>, Edge, In);
            CheckEdges<EdgeConnectionOptions>(user, user.InToEdges<UserOwnsCarEdge, Car>, Edge, InCars);
            CheckEdges<EdgeConnectionOptions>(user, user.OutToEdges<UserLikesUserEdge, User>, Edge, Out);
            CheckEdges<EdgeConnectionOptions<UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>>(
                user, user.InToEdges<UserLikesUserEdge, User, UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>, TypedEdge, In);
            CheckEdges<EdgeConnectionOptions<UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>>(
                user, user.OutToEdges<UserLikesUserEdge, User, UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>, TypedEdge, Out);
            CheckEdges<EdgeConnectionOptions>(user, user.InToEdges, Edge, InAll);
            CheckEdges<EdgeConnectionOptions>(user, user.OutToEdges, Edge, OutAll);
            CheckEdges<ToEdgeConnectionOptions>(user, user.InAndOutToEdges<UserLikesUserEdge>, ToEdge, InAndOut);

            var userOrDefault = Graph.NodeOrDefault<User>("1");
            CheckEdges<EdgeConnectionOptions>(userOrDefault, userOrDefault.InToEdges<UserLikesUserEdge, User>, Edge, In);
            CheckEdges<EdgeConnectionOptions>(userOrDefault, userOrDefault.InToEdges<UserOwnsCarEdge, Car>, Edge, InCars);
            CheckEdges<EdgeConnectionOptions>(userOrDefault, userOrDefault.OutToEdges<UserLikesUserEdge, User>, Edge, Out);
            CheckEdges<EdgeConnectionOptions<UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>>(
                userOrDefault, userOrDefault.InToEdges<UserLikesUserEdge, User, UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>, TypedEdge, In);
            CheckEdges<EdgeConnectionOptions<UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>>(
                userOrDefault, userOrDefault.OutToEdges<UserLikesUserEdge, User, UserLikesUserEdgeFilter, UserLikesUserEdgeOrder>, TypedEdge, Out);
            CheckEdges<EdgeConnectionOptions>(userOrDefault, userOrDefault.InToEdges, Edge, InAll);
            CheckEdges<EdgeConnectionOptions>(userOrDefault, userOrDefault.OutToEdges, Edge, OutAll);
            CheckEdges<ToEdgeConnectionOptions>(userOrDefault, userOrDefault.InAndOutToEdges<UserLikesUserEdge>, ToEdge, InAndOut);

            var relayed = new FluentNodeOrDefaultFromRelayNodeOrDefaultQuery<TestGraph, User>(user.GraphQueryService, user.Query, user.Key);
            CheckEdges<ToEdgeConnectionOptions>(relayed, relayed.InToEdges<UserLikesUserEdge, User>, ToEdge, In);
            CheckEdges<ToEdgeConnectionOptions>(relayed, relayed.InToEdges<UserOwnsCarEdge, Car>, ToEdge, InCars);
            CheckEdges<ToEdgeConnectionOptions>(relayed, relayed.OutToEdges<UserLikesUserEdge, User>, ToEdge, Out);
            var relayedCar = new FluentNodeOrDefaultFromRelayNodeOrDefaultQuery<TestGraph, Car>(user.GraphQueryService, user.Query, user.Key);
            CheckEdges<ToEdgeConnectionOptions>(relayedCar, relayedCar.OutToEdges<UserOwnsCarEdge, User>, ToEdge, OutOwners);
        }

        [TestMethod]
        public void NodesOfEdgesAreAdded()
        {
            var edges = Edges;
            var edge = Graph.Edge<UserLikesUserEdge, User, User>("1", "2");
            foreach (var tag in new[] { null, "t" })
            {
                Check(new InFromEdgeConnectionQuery(null, false, tag), edges.InFromEdges(tag), edges);
                Check(new OutFromEdgeConnectionQuery(null, false, tag), edges.OutFromEdges(tag), edges);
                Check(new InFromEdgeQuery(false, tag), edge.InFromEdge(tag), edge);
                Check(new OutFromEdgeQuery(false, tag), edge.OutFromEdge(tag), edge);
            }

            Check(new InAndOutFromEdgeConnectionQuery(null, false, null), edges.InAndOutFromEdges(), edges);
            Check(new InAndOutFromEdgeConnectionQuery(s_nodeFilter, false, "t"), edges.InAndOutFromEdges(o => o with { Filter = s_nodeFilter, Tag = "t" }), edges);
        }

        [TestMethod]
        public void PartsOfListsAreAdded()
        {
            var (users, edges) = (Users, Edges);
            foreach (var tag in new[] { null, "t" })
            {
                Check(new FirstNodeQuery(tag), users.First(tag), users);
                Check(new SingleNodeQuery(tag), users.Single(tag), users);
                Check(new FirstOrDefaultNodeQuery(tag), users.FirstOrDefault(tag), users);
                Check(new SingleOrDefaultNodeQuery(tag), users.SingleOrDefault(tag), users);
                Check(new FirstEdgeQuery(tag), edges.First(tag), edges);
                Check(new SingleEdgeQuery(tag), edges.Single(tag), edges);
                Check(new FirstOrDefaultEdgeQuery(tag), edges.FirstOrDefault(tag), edges);
                Check(new SingleOrDefaultEdgeQuery(tag), edges.SingleOrDefault(tag), edges);

                var whereNode = new WhereNodeConnectionQuery(_ => throw new NotSupportedException(), s_page, 25, false, tag);
                Check(whereNode, users.WhereAsync(_ => throw new NotSupportedException(), tag), users);
                Check(whereNode, users.WhereNodeAsync(_ => throw new NotSupportedException(), tag), users);
                Check(whereNode, users.Where(_ => true, tag), users);
                Check(whereNode, users.WhereNode(_ => true, tag), users);
                var whereEdge = new WhereEdgeConnectionQuery(_ => throw new NotSupportedException(), s_page, 25, false, tag);
                Check(whereEdge, edges.WhereAsync(_ => throw new NotSupportedException(), tag), edges);
                Check(whereEdge, edges.WhereEdgeAsync(_ => throw new NotSupportedException(), tag), edges);
                Check(whereEdge, edges.Where(_ => true, tag), edges);
                Check(whereEdge, edges.WhereEdge(_ => true, tag), edges);

                // The same query can be on both sides, and each has its own keys
                var zip = users.Zip(users, tag);
                Check(new ZipNodeConnectionQuery(users.Query, s_page, 25, tag), zip, users, 2);
                Assert.AreEqual(3, zip.Query.Nodes.ByKey.Count);
            }
        }
    }
}
