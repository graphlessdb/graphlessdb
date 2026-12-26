using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public interface IRequestService
    {
        Task<ImmutableList<LockedItemRequestAction>> GetItemRequestActionsAsync(
           Transaction transaction, CancellationToken cancellationToken);

        Task<ImmutableList<ItemRequestDetail>> GetItemRequestDetailsAsync(
            AmazonDynamoDBRequest request, CancellationToken cancellationToken);
    }
}
