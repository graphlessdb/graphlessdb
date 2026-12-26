/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Domain.Graph;
using Decision = GraphlessDB.Verified.StoreDecision;

namespace GraphlessDB.DynamoDB
{
    public static class AmazonDynamoDBClientExtensions
    {
        public static async Task BatchWriteItemAsync(
            this IAmazonDynamoDB source,
            BatchWriteItemRequest request,
            BatchWriteItemOptions options,
            CancellationToken cancellationToken)
        {
            var batchedRequests = request.ToBatchedRequests(options.BatchSize);
            foreach (var batchedRequest in batchedRequests)
            {
                await source.BatchWriteItemWithRetryAsync(batchedRequest, cancellationToken).ConfigureAwait(false);
            }
        }

        private static async Task BatchWriteItemWithRetryAsync(
            this IAmazonDynamoDB source,
            BatchWriteItemRequest request,
            CancellationToken cancellationToken)
        {
            var response = await source.BatchWriteItemAsync(request, cancellationToken).ConfigureAwait(false);
            for (var retry = 0; response.UnprocessedItems?.Count > 0; retry++)
            {
                await DelayRetryAsync(retry, cancellationToken).ConfigureAwait(false);
                response = await source.BatchWriteItemAsync(
                    new BatchWriteItemRequest
                    {
                        RequestItems = response.UnprocessedItems,
                        ReturnConsumedCapacity = request.ReturnConsumedCapacity,
                        ReturnItemCollectionMetrics = request.ReturnItemCollectionMetrics,
                    },
                    cancellationToken).ConfigureAwait(false);
            }
        }

        // DynamoDB can leave part of a batch undone, for example if it is busy
        internal static Task DelayRetryAsync(int retry, CancellationToken cancellationToken)
        {
            return Decision.__default.RetryRest(retry)
                ? Task.Delay(TimeSpan.FromMilliseconds((int)Decision.__default.RetryMilliseconds(retry)), cancellationToken)
                : throw new GraphlessDBThroughputExceededException("DynamoDB did not process every item in the batch");
        }
    }
}
