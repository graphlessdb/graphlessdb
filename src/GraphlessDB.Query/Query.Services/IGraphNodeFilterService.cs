using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services
{
    public interface IGraphNodeFilterService
    {
        bool IsPostFilteringRequired(
            INodeFilter? filter);

        NodePushdownQueryData? TryGetNodePushdownQueryData(
            string type,
            INodeFilter? filter,
            INodeOrder? order,
            CancellationToken cancellationToken);

        Task<bool> IsFilterMatchAsync(
            INode node,
            INodeFilter? filter,
            bool consistentRead,
            CancellationToken cancellationToken);
    }
}
