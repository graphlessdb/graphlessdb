using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services
{
    public interface IGraphEdgeFilterService
    {
        bool IsPostFilteringRequired(
            IEdgeFilter? filter);

        EdgePushdownQueryData? TryGetEdgePushdownQueryData(
            string? edgeTypeName,
            IEdgeFilter? filter,
            IEdgeOrder? order);

        Task<bool> IsFilterMatchAsync(
              IEdge edge,
              IEdgeFilter? filter,
              bool consistentRead,
              CancellationToken cancellationToken);
    }
}
