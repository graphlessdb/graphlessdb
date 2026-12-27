using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    internal static class BusyItems
    {
        public const int MaxAttempts = 5;

        private const string TransactionConflict = "TransactionConflict";

        public static bool IsCause(TransactionCanceledException ex)
        {
            return ex.CancellationReasons?.Any(r => r.Code == TransactionConflict) == true;
        }

        public static Task DelayAsync(int attempt, TimeProvider timeProvider, CancellationToken cancellationToken)
        {
            return Task.Delay(GetDelay(attempt, Random.Shared.NextDouble()), timeProvider, cancellationToken);
        }

        public static TimeSpan GetDelay(int attempt, double random)
        {
            return TimeSpan.FromMilliseconds((5 << attempt) * (0.5 + random));
        }

        public static async Task<TransactGetItemsResponse> TransactGetItemsWhenFreeAsync(
            this IAmazonDynamoDB client, TransactGetItemsRequest request, TimeProvider timeProvider, CancellationToken cancellationToken)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return await client.TransactGetItemsAsync(request, cancellationToken).ConfigureAwait(false);
                }
                catch (TransactionCanceledException ex) when (Verified.TransactionDecision.__default.TryAgain(attempt, MaxAttempts) && IsCause(ex))
                {
                    await DelayAsync(attempt, timeProvider, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }
}
