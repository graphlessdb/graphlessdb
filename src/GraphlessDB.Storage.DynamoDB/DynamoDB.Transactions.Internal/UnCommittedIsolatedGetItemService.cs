/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Decision = GraphlessDB.Verified.TransactionDecision;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    public class UnCommittedIsolatedGetItemService(
        IAmazonDynamoDB client,
        IVersionedItemStore versionedItemStore) : IIsolatedGetItemService<UnCommittedIsolationLevelServiceType>
    {
        public async Task<GetItemResponse> GetItemAsync(GetItemRequest request, CancellationToken cancellationToken)
        {
            var projection = new ItemProjection(request.ProjectionExpression, request.ExpressionAttributeNames);
            var response = await client.GetItemAsync(
                new GetItemRequest
                {
                    TableName = request.TableName,
                    Key = request.Key,
                    ConsistentRead = request.ConsistentRead,
                    ProjectionExpression = projection.RequestExpression,
                    ExpressionAttributeNames = projection.RequestNames,
                },
                cancellationToken);

            var item = GetItem(response.Item);
            return new GetItemResponse
            {
                Item = item,
                IsItemSet = item.Count > 0
            };
        }

        public async Task<BatchGetItemResponse> BatchGetItemAsync(BatchGetItemRequest request, CancellationToken cancellationToken)
        {
            var response = await client.BatchGetItemAsync(
                new BatchGetItemRequest
                {
                    RequestItems = request.RequestItems.ToDictionary(k => k.Key, v =>
                    {
                        var projection = new ItemProjection(v.Value.ProjectionExpression, v.Value.ExpressionAttributeNames);
                        return new KeysAndAttributes
                        {
                            ConsistentRead = v.Value.ConsistentRead,
                            Keys = v.Value.Keys,
                            ProjectionExpression = projection.RequestExpression,
                            ExpressionAttributeNames = projection.RequestNames,
                        };
                    }),
                    ReturnConsumedCapacity = request.ReturnConsumedCapacity,
                },
                cancellationToken);

            return new BatchGetItemResponse
            {
                // As DynamoDB does, leave out items that do not exist
                Responses = response
                    .Responses
                    .ToDictionary(k => k.Key, v => v.Value.Select(GetItem).Where(item => item.Count > 0).ToList()),

                // These are for the caller to request again, so must not include what was added to the request
                UnprocessedKeys = (response.UnprocessedKeys ?? [])
                    .ToDictionary(k => k.Key, v => new KeysAndAttributes
                    {
                        ConsistentRead = request.RequestItems[v.Key].ConsistentRead,
                        Keys = v.Value.Keys,
                        ProjectionExpression = request.RequestItems[v.Key].ProjectionExpression,
                        ExpressionAttributeNames = request.RequestItems[v.Key].ExpressionAttributeNames,
                    }),
            };
        }

        public async Task<TransactGetItemsResponse> TransactGetItemsAsync(TransactGetItemsRequest request, CancellationToken cancellationToken)
        {
            var response = await client.TransactGetItemsWhenFreeAsync(
                new TransactGetItemsRequest
                {
                    TransactItems = request
                        .TransactItems
                        .Select(i =>
                        {
                            var projection = new ItemProjection(i.Get.ProjectionExpression, i.Get.ExpressionAttributeNames);
                            return new TransactGetItem
                            {
                                Get = new Get
                                {
                                    TableName = i.Get.TableName,
                                    Key = i.Get.Key,
                                    ProjectionExpression = projection.RequestExpression,
                                    ExpressionAttributeNames = projection.RequestNames,
                                }
                            };
                        })
                        .ToList(),
                    ReturnConsumedCapacity = request.ReturnConsumedCapacity,
                },
                cancellationToken);

            return new TransactGetItemsResponse
            {
                Responses = response.Responses.Select(r => new ItemResponse { Item = GetItem(r.Item) }).ToList()
            };
        }

        // The item without its transaction attributes. A placeholder, saved to lock an item that does not exist, is left out.
        private Dictionary<string, AttributeValue> GetItem(Dictionary<string, AttributeValue>? item)
        {
            if (item == null || item.Count == 0)
            {
                return [];
            }

            var (itemRecord, transactionState) = versionedItemStore.GetItemRecordAndTransactionState(item);
            return Decision.__default.IsPlaceholder(transactionState.IsTransient, transactionState.IsApplied) ? [] : itemRecord;
        }
    }
}
