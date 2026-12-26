using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services.FileBased
{
    internal interface IFileBasedNodeEventProcessor
    {
        Task ProcessFileBasedNodeEventsAsync(CancellationToken cancellationToken);
    }
}
