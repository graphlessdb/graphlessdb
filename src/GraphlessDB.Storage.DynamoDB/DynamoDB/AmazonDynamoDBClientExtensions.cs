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
                await source.BatchWriteItemWithRetryAsync(batchedRequest, options.TimeProvider, cancellationToken).ConfigureAwait(false);
            }
        }

        private static async Task BatchWriteItemWithRetryAsync(
            this IAmazonDynamoDB source,
            BatchWriteItemRequest request,
            TimeProvider timeProvider,
            CancellationToken cancellationToken)
        {
            var response = await source.BatchWriteItemAsync(request, cancellationToken).ConfigureAwait(false);
            for (var retry = 0; response.UnprocessedItems?.Count > 0; retry++)
            {
                await DelayRetryAsync(retry, timeProvider, cancellationToken).ConfigureAwait(false);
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

        internal static Task DelayRetryAsync(int retry, TimeProvider timeProvider, CancellationToken cancellationToken)
        {
            return Decision.__default.RetryRest(retry)
                ? Task.Delay(TimeSpan.FromMilliseconds((int)Decision.__default.RetryMilliseconds(retry)), timeProvider, cancellationToken)
                : throw new GraphlessDBThroughputExceededException("DynamoDB did not process every item in the batch");
        }
    }
}
