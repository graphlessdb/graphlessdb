using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
    public interface IRDFTripleKeyValueStore
    {
        Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken);

        Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken);

        Task RunHouseKeepingAsync(CancellationToken cancellationToken);
    }
}
