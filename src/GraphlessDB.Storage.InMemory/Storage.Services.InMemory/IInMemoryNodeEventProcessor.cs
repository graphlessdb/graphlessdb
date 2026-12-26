using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services.InMemory
{
    internal interface IInMemoryNodeEventProcessor
    {
        Task ProcessInMemoryNodeEventsAsync(CancellationToken cancellationToken);
    }
}
