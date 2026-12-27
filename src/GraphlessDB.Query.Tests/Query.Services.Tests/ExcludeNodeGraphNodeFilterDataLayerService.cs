using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class ExcludeNodeGraphNodeFilterDataLayerService : IGraphNodeFilterDataLayerService
    {
        public Task<bool> IsNodeExcludedAsync(INode node, INodeFilter filter, CancellationToken cancellationToken)
        {
            return Task.FromResult(true);
        }

        public INodeFilter? TryGetDataLayerFilter(INodeFilter? filter, CancellationToken cancellationToken)
        {
            return filter;
        }
    }
}
