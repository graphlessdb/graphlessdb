using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    public interface IFullyAppliedRequestService
    {
        Task SetFullyAppliedAsync(TransactionVersion key, CancellationToken cancellationToken);

        Task<bool> IsFullyAppliedAsync(TransactionVersion key, CancellationToken cancellationToken);
    }
}
