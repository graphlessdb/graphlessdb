using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Domain.Graph.Services
{
    public sealed class EmptyGraphDBEventService : IGraphEventService
    {
        public Task OnNodeEventAsync(NodeEvent nodeEvent, CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }
    }
}
