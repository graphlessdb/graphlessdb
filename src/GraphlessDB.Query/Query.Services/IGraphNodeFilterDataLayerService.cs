using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services
{
    public interface IGraphNodeFilterDataLayerService
    {
        INodeFilter? TryGetDataLayerFilter(INodeFilter? filter, CancellationToken cancellationToken);

        Task<bool> IsNodeExcludedAsync(INode node, INodeFilter filter, CancellationToken cancellationToken);
    }
}
