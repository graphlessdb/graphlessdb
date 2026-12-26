using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
    public interface IRDFTripleIntegrityChecker
    {
        Task<RDFTripleIntegrityReport> CheckIntegrityAsync(CancellationToken cancellationToken);

        Task ClearAllDataAsync(CancellationToken cancellationToken);

        Task RemoveRdfTriplesAsync(ImmutableList<RDFTriple> values, CancellationToken cancellationToken);
    }
}
