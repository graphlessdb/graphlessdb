/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Linq;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services
{
    internal sealed class GraphNodeFilterService(
        IGraphNodeFilterDataLayerService nodeFilterDataLayerService,
        IGraphQueryService graphDataQueryService,
        IGraphCursorSerializationService cursorSerializer,
        IGraphQueryablePropertyService queryablePropertyService,
        IGraphSerializationService entityValueSerializer) : IGraphNodeFilterService
    {
        public bool IsPostFilteringRequired(INodeFilter? filter)
        {
            return filter != null;
        }


        public NodePushdownQueryData? TryGetNodePushdownQueryData(
            string type,
            INodeFilter? filter,
            INodeOrder? order,
            CancellationToken cancellationToken)
        {
            filter = nodeFilterDataLayerService.TryGetDataLayerFilter(filter, cancellationToken);
            var filterOld = AsEntityFilter(filter);
            var orderOld = AsOrder(order);
            var dataLayerOrder = TryGetDataLayerNodeOrder(type, filterOld, orderOld);
            if (dataLayerOrder == null)
            {
                return null;
            }

            var dataLayerFilter = TryGetDataLayerNodeFilter(dataLayerOrder, filterOld);
            return new NodePushdownQueryData(dataLayerOrder, dataLayerFilter);
        }

        public async Task<bool> IsFilterMatchAsync(
            INode node,
            INodeFilter? filter,
            bool consistentRead,
            CancellationToken cancellationToken)
        {
            var filterOld = AsEntityFilter(filter);

            var isValueMatch = filterOld
                .ValueFilterItems
                .All(filterItem => filterItem.IsMatch(node));

            if (!isValueMatch)
            {
                return false;
            }

            var edgeMatches = await Task.WhenAll(filterOld
                .EdgeFilterItems
                .Select(edgeFilter => IsEdgeFilterMatchAsync(node, edgeFilter, consistentRead, cancellationToken))).ConfigureAwait(false);

            if (edgeMatches.Any(m => !m))
            {
                return false;
            }

            if (filter != null && await nodeFilterDataLayerService.IsNodeExcludedAsync(node, filter, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }

            return true;
        }

        private OrderArguments? TryGetDataLayerNodeOrder(string type, NodeFilter filter, NodeOrder order)
        {
            // Use the order first
            if (order.Item != null)
            {
                if (!queryablePropertyService.IsQueryableProperty(type, order.Item.Name))
                {
                    throw new GraphlessDBOperationException("Cannot order using this property");
                }

                return new OrderArguments(order.Item.Name, order.Item.Value);
            }

            // If there is no order then use a filter if available
            var queryableFilterItem = filter
                .ValueFilterItems
                .FirstOrDefault(v => IsFilterPushdownSupported(type, v));

            return queryableFilterItem != null
                ? new OrderArguments(queryableFilterItem.Name, OrderDirection.Asc)
                : null;
        }

        private NodeFilterArguments? TryGetDataLayerNodeFilter(OrderArguments order, NodeFilter filter)
        {
            // Return a matching filter if there is one and if the operator and value are supported at the database level
            var matchingValueFilter = filter
                .ValueFilterItems
                .FirstOrDefault(v => v.Name == order.PropertyName && TryGetPropertyOperator(v.Value) != null);

            if (matchingValueFilter == null)
            {
                return null;
            }

            var propertyOperator = TryGetPropertyOperator(matchingValueFilter.Value) ?? throw new GraphlessDBOperationException("Expected property operator");
            var propertyValues = GetPropertyValues(matchingValueFilter.Value);
            return new NodeFilterArguments(propertyOperator, propertyValues);
        }

        public ImmutableList<string> GetPropertyValues(IValueFilter value)
        {
            return value switch
            {
                DateTimeFilter filter => GetPropertyValues(filter),
                EnumFilter filter => GetPropertyValues(filter),
                IdFilter filter => GetPropertyValues(filter),
                StringFilter filter => GetPropertyValues(filter),
                _ => throw new NotSupportedException(),
            };
        }

        private ImmutableList<string> GetPropertyValues(DateTimeFilter filter)
        {
            if (filter.Eq != null)
            {
                return [entityValueSerializer.GetPropertyAsString(filter.Eq)];
            }

            return [];
        }

        private ImmutableList<string> GetPropertyValues(EnumFilter filter)
        {
            if (filter.Eq != null)
            {
                return [entityValueSerializer.GetPropertyAsString(filter.Eq)];
            }

            return [];
        }

        private ImmutableList<string> GetPropertyValues(IdFilter filter)
        {
            if (filter.Eq != null)
            {
                return [entityValueSerializer.GetPropertyAsString(filter.Eq)];
            }

            return [];
        }

        private ImmutableList<string> GetPropertyValues(StringFilter filter)
        {
            if (filter.Eq != null)
            {
                return [entityValueSerializer.GetPropertyAsString(filter.Eq)];
            }

            if (filter.BeginsWith != null)
            {
                return [entityValueSerializer.GetPropertyAsString(filter.BeginsWith)];
            }

            if (filter.BeginsWithAny != null)
            {
                return [.. filter
                    .BeginsWithAny
                    .Select(entityValueSerializer.GetPropertyAsString)];
            }

            return [];
        }

        private static PropertyOperator? TryGetPropertyOperator(IValueFilter value)
        {
            return value switch
            {
                DateTimeFilter filter => TryGetPropertyOperator(filter),
                EnumFilter filter => TryGetPropertyOperator(filter),
                IdFilter filter => TryGetPropertyOperator(filter),
                StringFilter filter => TryGetPropertyOperator(filter),
                _ => throw new NotSupportedException(),
            };
        }

        private static PropertyOperator? TryGetPropertyOperator(DateTimeFilter filter)
        {
            if (filter.Eq != null)
            {
                return PropertyOperator.Equals;
            }

            return null;
        }

        private static PropertyOperator? TryGetPropertyOperator(EnumFilter filter)
        {
            if (filter.Eq != null)
            {
                return PropertyOperator.Equals;
            }

            return null;
        }

        private static PropertyOperator? TryGetPropertyOperator(IdFilter filter)
        {
            if (filter.Eq != null)
            {
                return PropertyOperator.Equals;
            }

            return null;
        }

        private static PropertyOperator? TryGetPropertyOperator(StringFilter filter)
        {
            if (filter.Eq != null)
            {
                return PropertyOperator.Equals;
            }

            if (filter.BeginsWith != null)
            {
                return PropertyOperator.StartsWith;
            }

            if (filter.BeginsWithAny != null)
            {
                return PropertyOperator.StartsWith;
            }

            return null;
        }

        private bool IsFilterPushdownSupported(string typeName, ValueFilterItem valueFilterItem)
        {
            if (!queryablePropertyService.IsQueryableProperty(typeName, valueFilterItem.Name))
            {
                return false;
            }

            if (TryGetPropertyOperator(valueFilterItem.Value) == null)
            {
                return false;
            }

            return true;
        }

        private async Task<bool> IsEdgeFilterMatchAsync(
            INode node,
            EdgeFilter filter,
            bool consistentRead,
            CancellationToken cancellationToken)
        {
            if (!filter.ValueFilterItems.IsEmpty)
            {
                // The filter does not say which of the node's edges it means
                throw new NotSupportedException("Filtering nodes by the properties of their edges is not supported");
            }

            if (filter.NodeInFilter != null && !await AreAllMatchesAsync(
                node, filter.NodeOutTypeName, filter.EdgeTypeName, graphDataQueryService.GetOutToEdgeConnectionAsync, e => e.InId, filter.NodeInFilter, consistentRead, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }

            return filter.NodeOutFilter == null || await AreAllMatchesAsync(
                node, filter.NodeInTypeName, filter.EdgeTypeName, graphDataQueryService.GetInToEdgeConnectionAsync, e => e.OutId, filter.NodeOutFilter, consistentRead, cancellationToken).ConfigureAwait(false);
        }

        // Is there a node at the other end of the edges, and do all of them match?
        private async Task<bool> AreAllMatchesAsync(
            INode node,
            string nodeTypeName,
            string edgeTypeName,
            Func<ToEdgeQueryRequest, CancellationToken, Task<ToEdgeQueryResponse>> getEdgesAsync,
            Func<EdgeKey, string> getOtherId,
            INodeFilter filter,
            bool consistentRead,
            CancellationToken cancellationToken)
        {
            var nodes = new RelayEdge<INode>(GetNodeByIdCursor(node), node).AsConnection();
            var page = ConnectionArguments.Default;
            var isAnyFound = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var edges = (await getEdgesAsync(
                    new ToEdgeQueryRequest(nodeTypeName, edgeTypeName, nodes, null, null, page, consistentRead), cancellationToken).ConfigureAwait(false)).Connection;

                // A node may be missing, as when following the edges
                var others = (await graphDataQueryService.TryGetNodesAsync(
                        new TryGetNodesRequest([.. edges.Edges.Select(e => getOtherId(e.Node))], consistentRead), cancellationToken).ConfigureAwait(false))
                    .Nodes
                    .WhereNotNull()
                    .ToImmutableList();

                var matches = await Task.WhenAll(others.Select(other => IsFilterMatchAsync(other.Node, filter, consistentRead, cancellationToken))).ConfigureAwait(false);
                if (matches.Contains(false))
                {
                    return false;
                }

                isAnyFound |= !others.IsEmpty;
                if (!edges.PageInfo.HasNextPage)
                {
                    return isAnyFound;
                }

                page = page.WithCursor(edges.PageInfo.EndCursor);
            }
        }

        private string GetNodeByIdCursor(INode node)
        {
            // TODO Check partition logic here
            var cursor = Cursor.Create(CursorNode.Empty with { HasType = new HasTypeCursor(node.Id, "0", []) });
            return cursorSerializer.Serialize(cursor);
        }

        // private static Connection<RelayEdge<INode>, INode> AsConnection(INode node)
        // {
        //     var cursor = CursorSerializer.Serialize(new Cursor(ImmutableList.Create(new CursorItem(new HasTypeCursor(node.Id), null, null, null, null, null))));
        //     return new Connection<RelayEdge<INode>, INode>(
        //         ImmutableList.Create(new RelayEdge<INode>(cursor, node)),
        //         new PageInfo(false, false, cursor, cursor));
        // }

        [UnconditionalSuppressMessage("ReflectionAnalysis", "IL2075:DynamicallyAccessedMembersAttribute")]
        public static NodeFilter AsEntityFilter(INodeFilter? source)
        {
            if (source == null)
            {
                return NodeFilter.Empty;
            }

            var valueFilterItems = source
                .GetType()
                .GetProperties()
                .Where(p => p.GetMethod != null && typeof(IValueFilter).IsAssignableFrom(p.GetMethod.ReturnType))
                .Select(p => new
                {
                    p.Name,
                    Value = (IValueFilter?)p.GetValue(source)
                })
                .Where(v => v.Value != null)
                .Select(v => new ValueFilterItem(v.Name, v.Value ?? throw new GraphlessDBOperationException("Expected value")))
                .ToImmutableList();

            var otherValueFilterItems = source
                .GetType()
                .GetProperties()
                .Where(p => p.GetMethod != null && typeof(IHasValueFilter).IsAssignableFrom(p.GetMethod.ReturnType))
                .Select(p => new
                {
                    p.Name,
                    Value = (IHasValueFilter?)p.GetValue(source)
                })
                .Where(v => v.Value != null)
                .Select(v => new ValueFilterItem(v.Name, v.Value?.GetValueFilter() ?? throw new GraphlessDBOperationException("Expected value filter")))
                .ToImmutableList();

            var edgeFilterItems = source
                .GetType()
                .GetProperties()
                .Where(p => p.GetMethod != null && typeof(IEdgeFilter).IsAssignableFrom(p.GetMethod.ReturnType))
                .Select(p => new
                {
                    p.Name,
                    Value = (IEdgeFilter?)p.GetValue(source)
                })
                .Select(v => v.Value?.GetEdgeFilter())
                .WhereNotNull()
                .ToImmutableList();

            // if (source is IEdgeFilter edgeFilter)
            // {
            //     return new EntityFilter(
            //         valueFilterItems.AddRange(otherValueFilterItems),
            //         edgeFilter.GetNodeInFilter(),
            //         edgeFilter.GetNodeOutFilter());
            // }

            return new NodeFilter(
                valueFilterItems.AddRange(otherValueFilterItems),
                edgeFilterItems);
        }

        [UnconditionalSuppressMessage("ReflectionAnalysis", "IL2075:DynamicallyAccessedMembersAttribute")]
        private static NodeOrder AsOrder(INodeOrder? source)
        {
            if (source == null)
            {
                return NodeOrder.Empty;
            }

            // if (source is EntityOrder entityOrder)
            // {
            //     return entityOrder;
            // }

            var orderItems = source
                .GetType()
                .GetProperties()
                .Select(p => new { p.Name, Value = (OrderDirection?)p.GetValue(source) })
                .Where(v => v.Value != null)
                .Select(v => new OrderItem(v.Name, v.Value ?? throw new GraphlessDBOperationException("Expected value")))
                .ToList();

            if (orderItems.Count > 1)
            {
                throw new GraphlessDBOperationException("Multiple order clauses not supported");
            }

            return new NodeOrder(orderItems.SingleOrDefault());
        }
    }
}
