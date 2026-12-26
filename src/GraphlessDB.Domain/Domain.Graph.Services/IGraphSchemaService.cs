using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Domain.Graph.Services
{
    public interface IGraphSchemaService
    {
        Task<GraphSchema> GetGraphSchemaAsync(CancellationToken cancellationToken);
    }
}
