using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Query.Services
{
    public interface IGraphHouseKeepingService
    {
        Task RunHouseKeepingAsync(CancellationToken cancellationToken);
    }
}
