using System;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;
using Decision = GraphlessDB.Verified.TransactionDecision;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public static class TransactionStoreExtensions
    {
        public static async Task<bool> TryRemoveAsync(this ITransactionStore source, TransactionId id, CancellationToken cancellationToken)
        {
            try
            {
                await source.RemoveAsync(id, cancellationToken).ConfigureAwait(false);
                return true;
            }
            catch (TransactionNotFoundException)
            {
                return false;
            }
        }

        public static async Task<bool> TryRemoveAsync(this ITransactionStore source, TransactionId id, TimeSpan deleteIfAfterDuration, CancellationToken cancellationToken)
        {
            return await source.TryRemoveAsync(id, deleteIfAfterDuration, TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }

        public static async Task<bool> TryRemoveAsync(
            this ITransactionStore source, TransactionId id, TimeSpan deleteIfAfterDuration, TimeProvider timeProvider, CancellationToken cancellationToken)
        {
            try
            {
                var transaction = await source.GetAsync(id, true, cancellationToken).ConfigureAwait(false);
                if (!Decision.__default.IsFinal(transaction.State.ToVerified()))
                {
                    throw new TransactionException(id.Id, "You can only delete a transaction that is committed or rolledback");
                }

                if (transaction.LastUpdateDateTime + deleteIfAfterDuration > timeProvider.GetUtcNow().UtcDateTime)
                {
                    return false;
                }

                return await source.TryRemoveAsync(id, cancellationToken).ConfigureAwait(false);
            }
            catch (TransactionNotFoundException)
            {
                return false;
            }
            catch (ConditionalCheckFailedException ex)
            {
                throw new TransactionException(id.Id, "Transaction was completed but could not be deleted", ex);
            }
        }
    }
}
