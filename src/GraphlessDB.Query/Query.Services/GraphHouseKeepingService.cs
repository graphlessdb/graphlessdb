using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Storage.Services;

namespace GraphlessDB.Query.Services
{
    internal sealed class GraphHouseKeepingService(IRDFTripleStore rdfTripleStore) : IGraphHouseKeepingService
    {
        public async Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            await rdfTripleStore.RunHouseKeepingAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
