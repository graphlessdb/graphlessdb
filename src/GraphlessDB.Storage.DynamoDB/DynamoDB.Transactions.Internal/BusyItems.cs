/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    /// <summary>
    /// DynamoDB cancels a transactional request if another is writing to one of its items at that moment. The AWS SDK
    /// does not try again.
    /// </summary>
    internal static class BusyItems
    {
        public const int MaxAttempts = 5;

        private const string TransactionConflict = "TransactionConflict";

        public static bool IsCause(TransactionCanceledException ex)
        {
            return ex.CancellationReasons?.Any(r => r.Code == TransactionConflict) == true;
        }

        public static Task DelayAsync(int attempt, CancellationToken cancellationToken)
        {
            return Task.Delay(GetDelay(attempt, Random.Shared.NextDouble()), cancellationToken);
        }

        /// <summary>
        /// Doubles each time, and differs between callers, so that they do not keep meeting.
        /// </summary>
        public static TimeSpan GetDelay(int attempt, double random)
        {
            return TimeSpan.FromMilliseconds((5 << attempt) * (0.5 + random));
        }

        public static async Task<TransactGetItemsResponse> TransactGetItemsWhenFreeAsync(
            this IAmazonDynamoDB client, TransactGetItemsRequest request, CancellationToken cancellationToken)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return await client.TransactGetItemsAsync(request, cancellationToken).ConfigureAwait(false);
                }
                catch (TransactionCanceledException ex) when (Verified.TransactionDecision.__default.TryAgain(attempt, MaxAttempts) && IsCause(ex))
                {
                    await DelayAsync(attempt, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }
}
