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
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Tests;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    /// <summary>
    /// Which part of each filter and order the store is given, and what is read to check the rest.
    /// </summary>
    [TestClass]
    public sealed class FilterCaseTests
    {
        private static readonly DateTime s_time = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        private static readonly User s_a = NewUser("a");
        private static readonly User s_b = NewUser("b");
        private static readonly UserLikesUserEdge s_edge = new(s_time, s_time, DateTime.MinValue, s_a.Id, s_b.Id, "a", "b");

        private static User NewUser(string name)
        {
            return new(GlobalId.Get<User>(name), VersionDetail.New, s_time, s_time, DateTime.MinValue, name);
        }

        private static GraphNodeFilterService NodeService(DataLayer? dataLayer = null, IGraphQueryService? graph = null, params string[] notQueryable)
        {
            return new(dataLayer ?? new DataLayer(), graph ?? new EmptyGraphQueryService(), new GraphCursorSerializationService(), new Queryable(notQueryable), new GraphSerializationService());
        }

        private static GraphEdgeFilterService EdgeService(IGraphQueryService? graph = null, params string[] notQueryable)
        {
            return new(NodeService(), graph ?? new EmptyGraphQueryService(), new Queryable(notQueryable));
        }

        private static string Show(NodePushdownQueryData? data)
        {
            return data == null ? "none" : $"{data.Order.PropertyName} {data.Order.Direction}"
                + (data.Filter == null ? "" : $" {data.Filter.PropertyOperator} {string.Join("|", data.Filter.PropertyValues)}");
        }

        private static string Show(EdgePushdownQueryData? data)
        {
            return $"{data!.Order?.PropertyName} {data.Order?.Direction} {data.Filter?.PropertyName} {data.Filter?.PropertyOperator} {data.Filter?.PropertyValue}".Trim();
        }

        [TestMethod]
        public void NodesAreReadByTheOrderOrElseByTheFirstFilterThatCanBe()
        {
            static string Get(INodeFilter? filter, INodeOrder? order = null, params string[] notQueryable)
            {
                return Show(NodeService(null, null, notQueryable).TryGetNodePushdownQueryData("User", filter, order, default));
            }

            var two = new Filter { Name = new StringFilter { Eq = "n" }, Other = new StringFilter { Eq = "o" } };

            Assert.AreEqual("Name Asc Equals n", Get(two));
            Assert.AreEqual("Other Asc Equals o", Get(two, null, "Name"));
            Assert.AreEqual("none", Get(two, null, "Name", "Other"));
            Assert.AreEqual("Other Asc Equals o", Get(new Filter { Name = new StringFilter { Ne = "n" }, Other = new StringFilter { Eq = "o" } }));
            Assert.AreEqual("Other Desc Equals o", Get(two, new Order { Other = OrderDirection.Desc }));
            Assert.AreEqual("Name Desc", Get(new Filter { Name = new StringFilter { Ne = "n" } }, new Order { Name = OrderDirection.Desc }));
            Assert.AreEqual("Name Asc StartsWith n", Get(new Filter { Name = new StringFilter { BeginsWith = "n" } }));
            Assert.AreEqual("Name Asc StartsWith n|m", Get(new Filter { Name = new StringFilter { BeginsWithAny = ["n", "m"] } }));
            Assert.AreEqual("none", Get(new Filter()));

            // Filters that hold another filter come after the others.
            Assert.AreEqual("First Asc Equals 1", Get(new HoldingFilter { First = new Holder("1"), Second = new Holder("2") }));
            Assert.AreEqual("Second Asc Equals 2", Get(new HoldingFilter { Second = new Holder("2") }));
            Assert.AreEqual("Second Asc Equals 2", Get(new HoldingFilter { First = new Holder("1"), Second = new Holder("2") }, null, "First"));

            // What cannot be read is not part of the filter
            Assert.AreEqual("none", Get(new SetOnlyFilter { Name = new StringFilter { Eq = "n" }, Held = new Holder("h"), Likes = new EdgesFilter() }));
            Assert.ThrowsException<NotSupportedException>(() => Get(new Filter { Unknown = new UnknownFilter() }));
        }

        [TestMethod]
        public async Task TheDataLayerCanChangeTheFilterAndLeaveNodesOut()
        {
            var layer = new DataLayer { Change = _ => new Filter { Other = new StringFilter { Eq = "o" } }, IsExcluded = true };
            Assert.AreEqual("Other Asc Equals o", Show(NodeService(layer).TryGetNodePushdownQueryData("User", new Filter { Name = new StringFilter { Eq = "n" } }, null, default)));

            // It is not asked when there is no filter, or when the node does not match it
            Assert.IsTrue(await NodeService(layer).IsFilterMatchAsync(s_a, null, false, default));
            Assert.IsFalse(await NodeService(layer).IsFilterMatchAsync(s_a, new UserFilter { Username = new StringFilter { Eq = "z" } }, false, default));
            Assert.AreEqual(0, layer.Asked);
            Assert.IsFalse(await NodeService(layer).IsFilterMatchAsync(s_a, new UserFilter { Username = new StringFilter { Eq = "a" } }, false, default));
            Assert.AreEqual(1, layer.Asked);
        }

        [TestMethod]
        public async Task OnlyTheSideOfTheEdgesThatIsFilteredIsRead()
        {
            var filter = new UserFilter { Username = new StringFilter { Eq = "b" } };
            static async Task<string> GetAsync(EdgesFilter edges)
            {
                var graph = Graph.Create();
                var isMatch = await NodeService(null, graph.Service).IsFilterMatchAsync(s_a, new EdgesOfNodeFilter { Likes = edges }, true, default);
                return $"{isMatch}: {string.Join(", ", graph.Requests)}";
            }

            Assert.AreEqual("True: Out Out a 0 True, nodes b True", await GetAsync(new EdgesFilter { In = filter }));
            Assert.AreEqual("True: In In a 0 True, nodes b True", await GetAsync(new EdgesFilter { Out = filter }));
            Assert.AreEqual("True: Out Out a 0 True, nodes b True, In In a 0 True, nodes b True", await GetAsync(new EdgesFilter { In = filter, Out = filter }));
            Assert.AreEqual("True: ", await GetAsync(new EdgesFilter()));
        }

        [TestMethod]
        public async Task NoMoreEdgesAreReadOnceItIsCancelled()
        {
            using var source = new CancellationTokenSource();
            var graph = Graph.Create();
            graph.HasNextPage = true;
            graph.OnRequest = () =>
            {
                if (graph.Requests.Count == 4)
                {
                    source.Cancel();
                }
            };
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => NodeService(null, graph.Service).IsFilterMatchAsync(
                s_a, new EdgesOfNodeFilter { Likes = new EdgesFilter { Out = new UserFilter() } }, false, source.Token));
            Assert.AreEqual(4, graph.Requests.Count);
        }

        [TestMethod]
        public void EdgesAreReadByTheOrderAndTheFilterThatMatchesIt()
        {
            static string Get(string? type, IEdgeFilter? filter, IEdgeOrder? order, params string[] notQueryable)
            {
                return Show(EdgeService(null, notQueryable).TryGetEdgePushdownQueryData(type, filter, order));
            }

            var likes = new UserLikesUserEdgeOrder { LikesUsername = OrderDirection.Desc };
            var name = new ValueFilterItem("LikesUsername", new StringFilter { Eq = "b" });
            var other = new ValueFilterItem("Other", new StringFilter { BeginsWith = "o" });

            Assert.AreEqual("", Get("E", null, null));
            Assert.AreEqual("LikesUsername Desc", Get("E", null, likes));
            Assert.AreEqual("LikesUsername Desc", Get(null, null, likes, "LikesUsername"));
            var error = Assert.ThrowsException<GraphlessDBOperationException>(() => Get("E", null, likes, "LikesUsername"));
            Assert.AreEqual("Cannot order using this property", error.Message);

            Assert.AreEqual("", Get("E", new NoEdgeFilter(), null));
            Assert.AreEqual("LikesUsername Desc", Get("E", new NoEdgeFilter(), likes));
            Assert.AreEqual("", Get("E", new EdgesFilter(), null));
            Assert.AreEqual("LikesUsername Desc", Get("E", new EdgesFilter(), likes));
            Assert.AreEqual("LikesUsername Equals b", Get("E", new EdgesFilter { Items = [name, other] }, null));
            Assert.AreEqual("LikesUsername Desc LikesUsername Equals b", Get("E", new EdgesFilter { Items = [other, name] }, likes));
            Assert.AreEqual("LikesUsername Desc", Get("E", new EdgesFilter { Items = [other] }, likes));

            var number = Assert.ThrowsException<NotSupportedException>(() => Get("E", new EdgesFilter { Items = [new ValueFilterItem("Age", new IntFilter { Eq = 1 })] }, null));
            Assert.AreEqual("IntFilter not supported", number.Message);
        }

        [TestMethod]
        public async Task AnEdgeWithoutTheNodeOfItsFilterDoesNotMatch()
        {
            var graph = Graph.Create();
            var service = EdgeService(graph.Service);
            var filters = new[] { new EdgesFilter { In = new UserFilter() }, new EdgesFilter { Out = new UserFilter() } };
            foreach (var filter in filters)
            {
                Assert.IsTrue(await service.IsFilterMatchAsync(s_edge, filter, false, default));
            }

            graph.IsMissing = true;
            foreach (var filter in filters)
            {
                Assert.IsFalse(await service.IsFilterMatchAsync(s_edge, filter, false, default));
            }

            Assert.AreEqual("nodes a False, nodes b False, nodes a False, nodes b False", string.Join(", ", graph.Requests));
        }

        private sealed class DataLayer : IGraphNodeFilterDataLayerService
        {
            public Func<INodeFilter?, INodeFilter?> Change { get; init; } = filter => filter;

            public bool IsExcluded { get; init; }

            public int Asked { get; private set; }

            public INodeFilter? TryGetDataLayerFilter(INodeFilter? filter, CancellationToken cancellationToken)
            {
                return Change(filter);
            }

            public Task<bool> IsNodeExcludedAsync(INode node, INodeFilter filter, CancellationToken cancellationToken)
            {
                Asked++;
                return Task.FromResult(IsExcluded);
            }
        }

        private sealed class Queryable(string[] exceptions) : IGraphQueryablePropertyService
        {
            public bool IsQueryableProperty(string typeName, string propertyName)
            {
                return !exceptions.Contains(propertyName);
            }
        }

#pragma warning disable CA1852 // DispatchProxy makes a subclass at run time
        // Every node has the edge to b, or from it, and every node is found unless they are missing
        private class Graph : DispatchProxy
#pragma warning restore CA1852
        {
            public List<string> Requests { get; } = [];

            public Action OnRequest { get; set; } = () => { };

            public bool HasNextPage { get; set; }

            public bool IsMissing { get; set; }

            public IGraphQueryService Service => (IGraphQueryService)(object)this;

            public static Graph Create()
            {
                return (Graph)(object)Create<IGraphQueryService, Graph>();
            }

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                static string Name(string id)
                {
                    return GlobalId.Parse(id).Id;
                }

                if (args![0] is TryGetNodesRequest nodes)
                {
                    Requests.Add($"nodes {string.Join(",", nodes.Ids.Select(Name))} {nodes.ConsistentRead}");
                    OnRequest();
                    return Task.FromResult(new TryGetNodesResponse([.. nodes.Ids.Select(id => IsMissing ? null : new RelayEdge<INode>("c", NewUser(Name(id))))]));
                }

                var request = (ToEdgeQueryRequest)args[0]!;
                var isIn = targetMethod!.Name == nameof(IGraphQueryService.GetInToEdgeConnectionAsync);
                var from = request.NodeConnection.Edges.Single();
                var cursor = new GraphCursorSerializationService().Deserialize(from.Cursor);
                Requests.Add($"{(isIn ? "In" : "Out")} {request.NodeTypeName} {Name(from.Node.Id)} {Collections.ImmutableTreeExtensions.GetRootNode(cursor.Items).HasType!.Partition} {request.ConsistentRead}");
                OnRequest();
                var key = isIn ? new EdgeKey(request.EdgeTypeName!, from.Node.Id, s_b.Id) : new EdgeKey(request.EdgeTypeName!, s_b.Id, from.Node.Id);
                return Task.FromResult(new ToEdgeQueryResponse(new Connection<RelayEdge<EdgeKey>, EdgeKey>([new RelayEdge<EdgeKey>("e", key)], new PageInfo(HasNextPage, false, "e", "e"))));
            }
        }

        private sealed class Filter : INodeFilter
        {
            public DateTimeFilter? CreatedAt { get; set; }

            public StringFilter? Name { get; set; }

            public StringFilter? Other { get; set; }

            public UnknownFilter? Unknown { get; set; }
        }

        private sealed class UnknownFilter : IValueFilter
        {
        }

        private sealed class Order : INodeOrder
        {
            public OrderDirection? CreatedAt { get; set; }

            public OrderDirection? Name { get; set; }

            public OrderDirection? Other { get; set; }
        }

        private sealed record Holder(string Value) : IHasValueFilter
        {
            public IValueFilter GetValueFilter()
            {
                return new StringFilter { Eq = Value };
            }
        }

        private sealed class HoldingFilter : INodeFilter
        {
            public DateTimeFilter? CreatedAt { get; set; }

            public Holder? First { get; set; }

            public Holder? Second { get; set; }
        }

        private sealed class SetOnlyFilter : INodeFilter
        {
            private readonly List<object?> _values = [];

            public DateTimeFilter? CreatedAt { get; set; }

            public StringFilter? Name { set => _values.Add(value); }

            public Holder? Held { set => _values.Add(value); }

            public EdgesFilter? Likes { set => _values.Add(value); }
        }

        private sealed class EdgesOfNodeFilter : INodeFilter
        {
            public DateTimeFilter? CreatedAt { get; set; }

            public EdgesFilter? Likes { get; set; }
        }

        private sealed class EdgesFilter : IEdgeFilter
        {
            public INodeFilter? In { get; set; }

            public INodeFilter? Out { get; set; }

            public ImmutableList<ValueFilterItem> Items { get; set; } = [];

            public EdgeFilter? GetEdgeFilter()
            {
                return new(nameof(UserLikesUserEdge), "In", "Out", In, Out, Items);
            }
        }

        private sealed class NoEdgeFilter : IEdgeFilter
        {
            public EdgeFilter? GetEdgeFilter()
            {
                return null;
            }
        }
    }
}
