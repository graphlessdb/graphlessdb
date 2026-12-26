using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Domain.Graph.Services
{
    public interface IGraphEventService
    {
        Task OnNodeEventAsync(NodeEvent nodeEvent, CancellationToken cancellationToken);
    }
}
