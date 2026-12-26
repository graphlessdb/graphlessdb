using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services
{
    internal sealed class GraphEdgeFilterService(
        IGraphNodeFilterService nodeFilterService,
        IGraphQueryService graphDataQueryService,
        IGraphQueryablePropertyService queryablePropertyService) : IGraphEdgeFilterService
    {
        public bool IsPostFilteringRequired(IEdgeFilter? filter)
        {
            return filter != null;
        }

        public async Task<bool> IsFilterMatchAsync(
            IEdge edge,
            IEdgeFilter? filter,
            bool consistentRead,
            CancellationToken cancellationToken)
        {
            var oldFilter = filter?.GetEdgeFilter();
            if (oldFilter?.ValueFilterItems.All(item => item.IsMatch(edge)) == false)
            {
                return false;
            }

            if (oldFilter?.NodeInFilter != null)
            {
                var nodeIn = await graphDataQueryService.TryGetNodeAsync(edge.InId, consistentRead, cancellationToken).ConfigureAwait(false);
                if (nodeIn == null || !await nodeFilterService.IsFilterMatchAsync(nodeIn.Node, oldFilter.NodeInFilter, consistentRead, cancellationToken).ConfigureAwait(false))
                {
                    return false;
                }
            }

            if (oldFilter?.NodeOutFilter != null)
            {
                var nodeOut = await graphDataQueryService.TryGetNodeAsync(edge.OutId, consistentRead, cancellationToken).ConfigureAwait(false);
                if (nodeOut == null || !await nodeFilterService.IsFilterMatchAsync(nodeOut.Node, oldFilter.NodeOutFilter, consistentRead, cancellationToken).ConfigureAwait(false))
                {
                    return false;
                }
            }

            return true;
        }

        public EdgePushdownQueryData? TryGetEdgePushdownQueryData(
            string? edgeTypeName,
            IEdgeFilter? filter,
            IEdgeOrder? order)
        {
            var orderArguments = TryGetOrderArguments(order);
            if (orderArguments != null && edgeTypeName != null && !queryablePropertyService.IsQueryableProperty(edgeTypeName, orderArguments.PropertyName))
            {
                throw new GraphlessDBOperationException("Cannot order using this property");
            }

            var filterArguments = TryGetFilterArguments(edgeTypeName, filter, order);
            return new EdgePushdownQueryData(orderArguments, filterArguments);
        }

        private EdgeFilterArguments? TryGetFilterArguments(string? edgeTypeName, IEdgeFilter? filter, IEdgeOrder? order)
        {
            if (filter == null)
            {
                return null;
            }

            var filterOld = filter.GetEdgeFilter();

            if (filterOld == null)
            {
                return null;
            }

            var orderArguments = TryGetOrderArguments(order);
            if (orderArguments != null)
            {
                var matchingValueFilter = filterOld
                    .ValueFilterItems
                    .SingleOrDefault(v => v.Name == orderArguments.PropertyName);

                if (matchingValueFilter != null)
                {
                    return TryGetFilterArguments(edgeTypeName ?? throw new NotSupportedException(), matchingValueFilter);
                }

                return null;
            }

            return filterOld
                .ValueFilterItems
                .Select(f => TryGetFilterArguments(edgeTypeName ?? throw new NotSupportedException(), f))
                .FirstOrDefault();
        }

        private static OrderArguments? TryGetOrderArguments(IEdgeOrder? order)
        {
            var orderOld = AsOrder(order);
            if (orderOld.Item == null)
            {
                return null;
            }

            return new OrderArguments(orderOld.Item.Name, orderOld.Item.Value);
        }

        private EdgeFilterArguments? TryGetFilterArguments(string typeName, ValueFilterItem valueFilter)
        {
            if (!queryablePropertyService.IsQueryableProperty(typeName, valueFilter.Name))
            {
                return null;
            }

            return valueFilter.Value switch
            {
                DateTimeFilter or EnumFilter or IdFilter => null,
                StringFilter typedFilter => TryGetFilterArguments(valueFilter.Name, typedFilter),
                IntFilter typedFilter => TryGetFilterArguments(valueFilter.Name, typedFilter),
                _ => throw new NotSupportedException(),
            };
        }

        private static EdgeFilterArguments? TryGetFilterArguments(string name, StringFilter filter)
        {
            if (filter.Eq != null)
            {
                return new EdgeFilterArguments(name, PropertyOperator.Equals, filter.Eq);
            }

            if (filter.BeginsWith != null)
            {
                return new EdgeFilterArguments(name, PropertyOperator.StartsWith, filter.BeginsWith);
            }

            return null;
        }

        private static EdgeFilterArguments? TryGetFilterArguments(string name, IntFilter filter)
        {
            throw new NotSupportedException("IntFilter not supported");
        }

        private static NodeOrder AsOrder(IEdgeOrder? source)
        {
            if (source == null)
            {
                return NodeOrder.Empty;
            }

            return new NodeOrder(source
                .GetType()
                .GetProperties()
                .Select(p => new { p.Name, Value = (OrderDirection?)p.GetValue(source) })
                .Where(v => v.Value != null)
                .Select(v => new OrderItem(v.Name, v.Value ?? throw new GraphlessDBOperationException("Expected value")))
                .SingleOrDefault());
        }
    }
}
