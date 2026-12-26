using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public static class ItemImageStoreExtensions
    {
        public static async Task DeleteItemImagesAsync(
            this IItemImageStore source, TransactionId id, CancellationToken cancellationToken)
        {
            var versions = await source.GetTransactionVersions(id, cancellationToken).ConfigureAwait(false);
            await Task.WhenAll(versions.Select(v => source.DeleteItemImagesAsync(v, cancellationToken))).ConfigureAwait(false);
        }

        public static async Task DeleteItemImagesAsync(
            this IItemImageStore source, Transaction transaction, CancellationToken cancellationToken)
        {
            await Task.WhenAll(transaction
                .Requests
                .Select(r => new TransactionVersion(transaction.Id, r.Id))
                .Select(v => source.DeleteItemImagesAsync(v, cancellationToken))).ConfigureAwait(false);
        }
    }
}
