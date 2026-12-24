/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Domain.Graph;
using GraphlessDB.DynamoDB;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Linq;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Storage.Services.DynamoDB
{
    internal sealed class AmazonDynamoDBRDFTripleStore(
        IOptionsSnapshot<RDFTripleStoreOptions> options,
        IAmazonDynamoDBWithTransactions client,
        IAmazonDynamoDBRDFTripleItemService dataModelMapper,
        IRDFTripleStoreConsumedCapacity rdfTripleStoreConsumedCapacity,
        ILogger<AmazonDynamoDBRDFTripleStore> logger) : IRDFTripleStore<StoreType.Data>
    {
        private const int MaxRetries = 7;

        public async Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
           GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            if (request.Keys.IsEmpty)
            {
                return new GetRDFTriplesResponse([], RDFTripleStoreConsumedCapacity.None());
            }

            // DynamoDB does not allow a key to be repeated
            var responses = await Task.WhenAll(request
                .Keys
                .Distinct()
                .ToImmutableList()
                .ToImmutableListBatches(100)
                .Select(keys => new GetRDFTriplesRequest(request.TableName, keys, request.ConsistentRead))
                .Select(async batchedRequest =>
                {
                    var dynamoDBRequest = ToDynamoDBRequest(batchedRequest);
                    var dynamoDBResponse = await BatchGetItemAsync(dynamoDBRequest, cancellationToken);
                    var response = FromDynamoDBResponse(dynamoDBResponse);
                    for (var retry = 0; dynamoDBResponse.UnprocessedKeys?.Count > 0; retry++)
                    {
                        await DelayAsync(retry, cancellationToken);
                        dynamoDBResponse = await BatchGetItemAsync(
                            new BatchGetItemRequest
                            {
                                RequestItems = dynamoDBResponse.UnprocessedKeys,
                                ReturnConsumedCapacity = dynamoDBRequest.ReturnConsumedCapacity,
                            },
                            cancellationToken);
                        var next = FromDynamoDBResponse(dynamoDBResponse);
                        response = (response.Items.AddRange(next.Items), Add(response.ConsumedCapacity, next.ConsumedCapacity));
                    }

                    return response;
                }));

            var itemsByKey = responses.SelectMany(r => r.Items).ToImmutableDictionary(k => k.AsKey());
            var consumedCapacity = responses.Aggregate(RDFTripleStoreConsumedCapacity.None(), (acc, cur) => Add(acc, cur.ConsumedCapacity));
            rdfTripleStoreConsumedCapacity.AddConsumedCapacity(consumedCapacity);
            return new GetRDFTriplesResponse(request.Keys.Select(key => itemsByKey.GetValueOrDefault(key)).ToImmutableList(), consumedCapacity);
        }

        // DynamoDB may leave part of a batch undone, for example if it is busy
        private static async Task DelayAsync(int retry, CancellationToken cancellationToken)
        {
            if (retry >= MaxRetries)
            {
                throw new GraphlessDBThroughputExceededException("DynamoDB did not process every item in the batch");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(25 << retry), cancellationToken);
        }

        public async Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request.CheckItemsAreDistinct();
            var response = request.DisableTransaction
                ? await WriteRDFTriplesWithoutTransactionAsync(request, cancellationToken)
                : await WriteRDFTriplesWithTransactionAsync(request, cancellationToken);
            rdfTripleStoreConsumedCapacity.AddConsumedCapacity(response.ConsumedCapacity);
            return response;
        }

        public async Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            await client.RunHouseKeepingAsync(
                new RunHouseKeepingRequest(100, TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(5)),
                cancellationToken);
        }

        private async Task<WriteRDFTriplesResponse> WriteRDFTriplesWithoutTransactionAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            if (request.Items.IsEmpty)
            {
                return new WriteRDFTriplesResponse(
                    RDFTripleStoreConsumedCapacity.None());
            }

            var dynamoDbRequests = ToBatchWriteItemRequests(request);
            var consumedCapacities = await Task.WhenAll(dynamoDbRequests.Select(async dynamoDbRequest =>
            {
                var response = await BatchWriteItemAsync(dynamoDbRequest, cancellationToken);
                var consumedCapacity = FromConsumedCapacity(response.ConsumedCapacity);
                for (var retry = 0; response.UnprocessedItems?.Count > 0; retry++)
                {
                    await DelayAsync(retry, cancellationToken);
                    response = await BatchWriteItemAsync(
                        new BatchWriteItemRequest
                        {
                            RequestItems = response.UnprocessedItems,
                            ReturnConsumedCapacity = dynamoDbRequest.ReturnConsumedCapacity,
                        },
                        cancellationToken);
                    consumedCapacity = Add(consumedCapacity, FromConsumedCapacity(response.ConsumedCapacity));
                }

                return consumedCapacity;
            }));

            return new WriteRDFTriplesResponse(consumedCapacities.Aggregate(RDFTripleStoreConsumedCapacity.None(), Add));
        }

        private async Task<WriteRDFTriplesResponse> WriteRDFTriplesWithTransactionAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            if (request.Items.IsEmpty)
            {
                return new WriteRDFTriplesResponse(
                    RDFTripleStoreConsumedCapacity.None());
            }

            var dynamoDbRequest = ToTransactWriteItemsRequest(request);
            var response = await TransactWriteItemsAsync(dynamoDbRequest, cancellationToken);
            return new WriteRDFTriplesResponse(FromConsumedCapacity(response.ConsumedCapacity));
        }

        public async Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var dynamoDBRequest = ToDynamoDBRequest(request);
            var (items, hasNextPage, consumedCapacity) = await GetPageAsync(request.Limit, async (startKey, limit) =>
            {
                dynamoDBRequest.ExclusiveStartKey = startKey ?? dynamoDBRequest.ExclusiveStartKey;
                dynamoDBRequest.Limit = limit;
                var response = await ScanAsync(dynamoDBRequest, cancellationToken);
                return (response.Items, response.LastEvaluatedKey, response.ConsumedCapacity);
            });
            return new ScanRDFTriplesResponse(items, hasNextPage, consumedCapacity);
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            return QueryAsync(ToDynamoDBRequest(request), request.Limit, cancellationToken);
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            return QueryAsync(ToDynamoDBRequest(request), request.Limit, cancellationToken);
        }

        private async Task<QueryRDFTriplesResponse> QueryAsync(QueryRequest dynamoDBRequest, int pageLimit, CancellationToken cancellationToken)
        {
            var (items, hasNextPage, consumedCapacity) = await GetPageAsync(pageLimit, async (startKey, limit) =>
            {
                dynamoDBRequest.ExclusiveStartKey = startKey ?? dynamoDBRequest.ExclusiveStartKey;
                dynamoDBRequest.Limit = limit;
                var response = await QueryAsync(dynamoDBRequest, cancellationToken);
                return (response.Items, response.LastEvaluatedKey, response.ConsumedCapacity);
            });
            return new QueryRDFTriplesResponse(items, hasNextPage, consumedCapacity);
        }

        // Reads until the page is full, as DynamoDB returns fewer items if they are large, or if some of them are only
        // locks on items that do not exist. It also says that there may be more items whenever the limit is reached, so
        // this reads one more than was asked for to find out. StoreReads in StoreContract.dfy proves the result exact.
        private async Task<(ImmutableList<RDFTriple> Items, bool HasNextPage, RDFTripleStoreConsumedCapacity ConsumedCapacity)> GetPageAsync(
            int limit,
            Func<Dictionary<string, AttributeValue>?, int, Task<(List<Dictionary<string, AttributeValue>> Items, Dictionary<string, AttributeValue>? LastEvaluatedKey, ConsumedCapacity? ConsumedCapacity)>> readAsync)
        {
            var items = ImmutableList<RDFTriple>.Empty;
            var consumedCapacity = RDFTripleStoreConsumedCapacity.None();
            Dictionary<string, AttributeValue>? startKey = null;
            do
            {
                var response = await readAsync(startKey, limit < int.MaxValue ? limit + 1 - items.Count : limit);
                items = items.AddRange(response.Items.Where(item => !IsTransient(item)).Select(dataModelMapper.ToRDFTriple));
                consumedCapacity = Add(consumedCapacity, FromConsumedCapacity(response.ConsumedCapacity));
                startKey = response.LastEvaluatedKey;
            }
            while (Verified.StoreDecision.__default.ReadOn(items.Count, limit, startKey?.Count > 0));

            rdfTripleStoreConsumedCapacity.AddConsumedCapacity(consumedCapacity);
            return (items.Count > limit ? items.GetRange(0, limit) : items, items.Count > limit, consumedCapacity);
        }

        // DynamoDB does not allow an empty prefix
        private static string GetKeyCondition(string keyName, string predicateBeginsWith)
        {
            var condition = $"#{keyName} = :{keyName}";
            return predicateBeginsWith.Length == 0
                ? condition
                : $"{condition} AND begins_with(#{nameof(RDFTriple.Predicate)}, :{nameof(RDFTriple.Predicate)})";
        }

        private static Dictionary<string, string> GetKeyConditionNames(string keyName, string predicateBeginsWith)
        {
            var names = new Dictionary<string, string> { [$"#{keyName}"] = keyName };
            if (predicateBeginsWith.Length > 0)
            {
                names.Add($"#{nameof(RDFTriple.Predicate)}", nameof(RDFTriple.Predicate));
            }

            return names;
        }

        private static Dictionary<string, AttributeValue> GetKeyConditionValues(string keyName, string key, string predicateBeginsWith)
        {
            var values = new Dictionary<string, AttributeValue> { [$":{keyName}"] = AttributeValueFactory.CreateS(key) };
            if (predicateBeginsWith.Length > 0)
            {
                values.Add($":{nameof(RDFTriple.Predicate)}", AttributeValueFactory.CreateS(predicateBeginsWith));
            }

            return values;
        }

        private QueryRequest ToDynamoDBRequest(QueryRDFTriplesByPartitionAndPredicateRequest request)
        {
            return new QueryRequest
            {
                TableName = request.TableName,
                IndexName = GetByPredicateIndexName(request.TableName),
                KeyConditionExpression = GetKeyCondition(nameof(RDFTriple.Partition), request.PredicateBeginsWith),
                ExpressionAttributeNames = GetKeyConditionNames(nameof(RDFTriple.Partition), request.PredicateBeginsWith),
                ExpressionAttributeValues = GetKeyConditionValues(nameof(RDFTriple.Partition), request.Partition, request.PredicateBeginsWith),
                ExclusiveStartKey = request.ExclusiveStartKey != null
                    ? dataModelMapper.ToAttributeMap(request.ExclusiveStartKey)
                    : null,
                ScanIndexForward = request.ScanIndexForward,
                ConsistentRead = false, // NOT ALLOWED ON GLOBAL SECONDARY INDEXES
                ReturnConsumedCapacity = GetReturnConsumedCapacity()
            };
        }

        private QueryRequest ToDynamoDBRequest(QueryRDFTriplesRequest request)
        {
            return new QueryRequest
            {
                TableName = request.TableName,
                KeyConditionExpression = GetKeyCondition(nameof(RDFTriple.Subject), request.PredicateBeginsWith),
                ExpressionAttributeNames = GetKeyConditionNames(nameof(RDFTriple.Subject), request.PredicateBeginsWith),
                ExpressionAttributeValues = GetKeyConditionValues(nameof(RDFTriple.Subject), request.Subject, request.PredicateBeginsWith),
                ExclusiveStartKey = request.ExclusiveStartKey != null
                    ? dataModelMapper.ToAttributeMap(request.ExclusiveStartKey)
                    : null,
                ScanIndexForward = request.ScanIndexForward,
                ConsistentRead = request.ConsistentRead,
                ReturnConsumedCapacity = GetReturnConsumedCapacity()
            };
        }

        private BatchGetItemRequest ToDynamoDBRequest(
            GetRDFTriplesRequest request)
        {
            return new BatchGetItemRequest
            {
                ReturnConsumedCapacity = GetReturnConsumedCapacity(),
                RequestItems = new Dictionary<string, KeysAndAttributes> {{
                    request.TableName,
                    new KeysAndAttributes {
                        ConsistentRead = request.ConsistentRead,
                        Keys = request
                            .Keys
                            .Select(dataModelMapper.ToAttributeMap)
                            .ToList()}}}
            };
        }

        private ScanRequest ToDynamoDBRequest(ScanRDFTriplesRequest request)
        {
            return new ScanRequest
            {
                TableName = request.TableName,
                ExclusiveStartKey = request.ExclusiveStartKey != null
                    ? dataModelMapper.ToAttributeMap(request.ExclusiveStartKey)
                    : null,
                ConsistentRead = request.ConsistentRead,
                ReturnConsumedCapacity = GetReturnConsumedCapacity()
            };
        }

        private static string GetByPredicateIndexName(string tableName)
        {
            return $"{tableName}ByPredicate";
        }

#pragma warning disable IDE0051 // Remove unused private members
        private static string GetByIndexedObjectIndexName(string tableName)
        {
            return $"{tableName}ByIndexedObject";
        }
#pragma warning restore IDE0051 // Remove unused private members

        private (ImmutableList<RDFTriple> Items, RDFTripleStoreConsumedCapacity ConsumedCapacity) FromDynamoDBResponse(BatchGetItemResponse response)
        {
            return (
                response
                    .Responses
                    .SelectMany(r => r.Value)
                    .Where(item => !IsTransient(item))
                    .Select(dataModelMapper.ToRDFTriple)
                    .ToImmutableList(),
                FromConsumedCapacity(response.ConsumedCapacity));
        }

        private static ImmutableList<Tuple<TransactWriteItem, CancellationReason>> GetCancellationReasons(
            TransactionCanceledException exception, TransactWriteItemsRequest request)
        {
            return exception
                .CancellationReasons
                .Select((cr, i) =>
                {
                    return new
                    {
                        TransactionItem = request.TransactItems[i],
                        CancellationReason = cr
                    };
                })
                .Where(f => f.CancellationReason.Code != "None")
                .Select(f => new Tuple<TransactWriteItem, CancellationReason>(f.TransactionItem, f.CancellationReason))
                .ToImmutableList();
        }

        private TransactWriteItemsRequest ToTransactWriteItemsRequest(
            WriteRDFTriplesRequest request)
        {
            return new TransactWriteItemsRequest
            {
                ClientRequestToken = request.ClientRequestToken,
                ReturnConsumedCapacity = GetReturnConsumedCapacity(),
                TransactItems = request
                    .Items
                    .Select(ToTransactWriteItem)
                    .ToList(),
            };
        }

        private ImmutableList<BatchWriteItemRequest> ToBatchWriteItemRequests(WriteRDFTriplesRequest request)
        {
            return request
               .Items
               .ToImmutableListBatches(25)
               .Select(items => ToBatchWriteItemRequest(request with { Items = items }))
               .ToImmutableList();
        }

        private BatchWriteItemRequest ToBatchWriteItemRequest(WriteRDFTriplesRequest request)
        {

            return new BatchWriteItemRequest
            {
                ReturnConsumedCapacity = GetReturnConsumedCapacity(),
                RequestItems = request
                    .Items
                    .GroupBy(item => item.GetTableNameAndKey().TableName)
                    .ToDictionary(k => k.Key, v => v.Select(ToWriteRequest).ToList())
            };
        }

        private WriteRequest ToWriteRequest(WriteRDFTriple value)
        {
            if (value.Delete != null)
            {
                return new WriteRequest(
                    new DeleteRequest(
                        dataModelMapper.ToAttributeMap(value.Delete.Key)));
            }

            throw new NotSupportedException("Only Deletes without a transaction are supported");
        }

        private static bool IsTransient(Dictionary<string, AttributeValue> value)
        {
            return value.ContainsKey(ItemAttributeName.TRANSIENT.Value);
        }

        private TransactWriteItem ToTransactWriteItem(
            WriteRDFTriple value)
        {
            if (value.Add != null)
            {
                return new TransactWriteItem
                {
                    Put = new Put
                    {
                        TableName = value.Add.TableName,
                        Item = dataModelMapper.ToAttributeMap(value.Add.Item),
                        ConditionExpression = GetConditionExpression(false, VersionDetailCondition.None),
                    }
                };
            }

            if (value.Update != null)
            {
                return new TransactWriteItem
                {
                    Put = new Put
                    {
                        TableName = value.Update.TableName,
                        Item = dataModelMapper.ToAttributeMap(value.Update.Item),
                        ConditionExpression = GetConditionExpression(true, value.Update.VersionDetailCondition),
                        ExpressionAttributeNames = GetExpressionAttributeNames(value.Update.VersionDetailCondition)
                            .ToDictionary(),
                        ExpressionAttributeValues = GetExpressionAttributeValues(value.Update.VersionDetailCondition)
                            .ToDictionary(),
                    }
                };
            }

            if (value.Delete != null)
            {
                return new TransactWriteItem
                {
                    Delete = new Delete
                    {
                        TableName = value.Delete.TableName,
                        Key = dataModelMapper.ToAttributeMap(value.Delete.Key),
                        ConditionExpression = GetConditionExpression(true, value.Delete.VersionDetailCondition),
                        ExpressionAttributeNames = GetExpressionAttributeNames(value.Delete.VersionDetailCondition)
                            .ToDictionary(),
                        ExpressionAttributeValues = GetExpressionAttributeValues(value.Delete.VersionDetailCondition)
                            .ToDictionary(),
                    }
                };
            }

            if (value.IncrementAllEdgesVersion != null)
            {
                return new TransactWriteItem
                {
                    Update = new Update
                    {
                        TableName = value.IncrementAllEdgesVersion.TableName,
                        Key = dataModelMapper.ToAttributeMap(value.IncrementAllEdgesVersion.Key),
                        UpdateExpression = $"SET #{nameof(RDFTriple.VersionDetail)}.#{nameof(VersionDetail.AllEdgesVersion)} = #{nameof(RDFTriple.VersionDetail)}.#{nameof(VersionDetail.AllEdgesVersion)} + :incrementValue",
                        ConditionExpression = GetConditionExpression(true, value.IncrementAllEdgesVersion.VersionDetailCondition),
                        ExpressionAttributeNames = GetExpressionAttributeNames(value.IncrementAllEdgesVersion.VersionDetailCondition, true)
                            .ToDictionary(),
                        ExpressionAttributeValues = GetExpressionAttributeValues(value.IncrementAllEdgesVersion.VersionDetailCondition)
                            .Add(":incrementValue", AttributeValueFactory.CreateN("1"))
                            .ToDictionary(),
                    }
                };
            }

            if (value.UpdateAllEdgesVersion != null)
            {
                return new TransactWriteItem
                {
                    Update = new Update
                    {
                        TableName = value.UpdateAllEdgesVersion.TableName,
                        Key = dataModelMapper.ToAttributeMap(value.UpdateAllEdgesVersion.Key),
                        UpdateExpression = $"SET #{nameof(RDFTriple.VersionDetail)}.#{nameof(VersionDetail.AllEdgesVersion)} = :{nameof(VersionDetail.AllEdgesVersion)}_new",
                        ConditionExpression = GetConditionExpression(true, value.UpdateAllEdgesVersion.VersionDetailCondition),
                        ExpressionAttributeNames = GetExpressionAttributeNames(value.UpdateAllEdgesVersion.VersionDetailCondition, true)
                            .ToDictionary(),
                        ExpressionAttributeValues = GetExpressionAttributeValues(value.UpdateAllEdgesVersion.VersionDetailCondition)
                            .Add(
                                $":{nameof(VersionDetail.AllEdgesVersion)}_new",
                                AttributeValueFactory.CreateN(value.UpdateAllEdgesVersion.AllEdgesVersion.ToString(CultureInfo.InvariantCulture)))
                            .ToDictionary(),
                    }
                };
            }

            if (value.CheckRDFTripleVersion != null)
            {
                return new TransactWriteItem
                {
                    ConditionCheck = new ConditionCheck
                    {
                        TableName = value.CheckRDFTripleVersion.TableName,
                        Key = dataModelMapper.ToAttributeMap(value.CheckRDFTripleVersion.Key),
                        ConditionExpression = GetConditionExpression(true, value.CheckRDFTripleVersion.VersionDetailCondition),
                        ExpressionAttributeNames = GetExpressionAttributeNames(value.CheckRDFTripleVersion.VersionDetailCondition)
                            .ToDictionary(),
                        ExpressionAttributeValues = GetExpressionAttributeValues(value.CheckRDFTripleVersion.VersionDetailCondition)
                            .ToDictionary(),
                    }
                };
            }

            throw new NotSupportedException();
        }

        private static ImmutableDictionary<string, AttributeValue> GetExpressionAttributeValues(
            VersionDetailCondition versionDetailCondition)
        {
            var values = ImmutableDictionary<string, AttributeValue>.Empty;
            if (versionDetailCondition.NodeVersion.HasValue)
            {
                values = values.Add(
                    $":{nameof(VersionDetail.NodeVersion)}",
                    AttributeValueFactory.CreateN(versionDetailCondition.NodeVersion.Value.ToString(CultureInfo.InvariantCulture)));
            }

            if (versionDetailCondition.AllEdgesVersion.HasValue)
            {
                values = values.Add(
                    $":{nameof(VersionDetail.AllEdgesVersion)}",
                    AttributeValueFactory.CreateN(versionDetailCondition.AllEdgesVersion.Value.ToString(CultureInfo.InvariantCulture)));
            }

            return values;
        }

        private static ImmutableDictionary<string, string> GetExpressionAttributeNames(
            VersionDetailCondition versionDetailCondition,
            bool forceAddAllEdgesVersion = false)
        {
            var names = ImmutableDictionary<string, string>.Empty;
            if (forceAddAllEdgesVersion || versionDetailCondition.NodeVersion.HasValue || versionDetailCondition.AllEdgesVersion.HasValue)
            {
                names = names.Add($"#{nameof(RDFTriple.VersionDetail)}", nameof(RDFTriple.VersionDetail));
            }

            if (versionDetailCondition.NodeVersion.HasValue)
            {
                names = names.Add($"#{nameof(VersionDetail.NodeVersion)}", nameof(VersionDetail.NodeVersion));
            }

            if (forceAddAllEdgesVersion || versionDetailCondition.AllEdgesVersion.HasValue)
            {
                names = names.Add($"#{nameof(VersionDetail.AllEdgesVersion)}", nameof(VersionDetail.AllEdgesVersion));
            }

            return names;
        }

        private static string? GetConditionExpression(bool exists, VersionDetailCondition versionDetailCondition)
        {
            var conditions = new List<string>();
            if (exists)
            {
                conditions.Add($"attribute_exists({nameof(RDFTriple.Subject)})");
            }
            else
            {
                conditions.Add($"attribute_not_exists({nameof(RDFTriple.Subject)})");
            }

            if (versionDetailCondition.NodeVersion.HasValue)
            {
                conditions.Add($"#{nameof(RDFTriple.VersionDetail)}.#{nameof(VersionDetail.NodeVersion)} = :{nameof(VersionDetail.NodeVersion)}");
            }

            if (versionDetailCondition.AllEdgesVersion.HasValue)
            {
                conditions.Add($"#{nameof(RDFTriple.VersionDetail)}.#{nameof(VersionDetail.AllEdgesVersion)} = :{nameof(VersionDetail.AllEdgesVersion)}");
            }

            return conditions.Count == 0
                ? null
                : string.Join(" AND ", conditions);
        }

        private static string ToItemString(
            TransactWriteItem transactionItem)
        {
            if (transactionItem.ConditionCheck != null)
            {
                return string.Join(" ", transactionItem.ConditionCheck.Key.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            if (transactionItem.Put != null)
            {
                return string.Join(" ", transactionItem.Put.Item.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            if (transactionItem.Delete != null)
            {
                return string.Join(" ", transactionItem.Delete.Key.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            if (transactionItem.Update != null)
            {
                return string.Join(" ", transactionItem.Update.Key.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            throw new NotSupportedException("TransactionItem with no Put, Delete or Update not supported");
        }

        private static string ToConditionExpressionString(
            TransactWriteItem transactionItem)
        {
            if (transactionItem.ConditionCheck != null)
            {
                return transactionItem.ConditionCheck.ConditionExpression;
            }

            if (transactionItem.Put != null)
            {
                return transactionItem.Put.ConditionExpression;
            }

            if (transactionItem.Delete != null)
            {
                return transactionItem.Delete.ConditionExpression;
            }

            if (transactionItem.Update != null)
            {
                return transactionItem.Update.ConditionExpression;
            }

            throw new NotSupportedException("TransactionItem with no Put, Delete or Update not supported");
        }

        private static string ToConditionExpressionNamesString(
            TransactWriteItem transactionItem)
        {
            if (transactionItem.ConditionCheck != null)
            {
                return string.Join(" ", transactionItem.ConditionCheck.ExpressionAttributeNames.Select(i => $"{i.Key}:{i.Value}"));
            }

            if (transactionItem.Put != null)
            {
                return string.Join(" ", transactionItem.Put.ExpressionAttributeNames.Select(i => $"{i.Key}:{i.Value}"));
            }

            if (transactionItem.Delete != null)
            {
                return string.Join(" ", transactionItem.Delete.ExpressionAttributeNames.Select(i => $"{i.Key}:{i.Value}"));
            }

            if (transactionItem.Update != null)
            {
                return string.Join(" ", transactionItem.Update.ExpressionAttributeNames.Select(i => $"{i.Key}:{i.Value}"));
            }

            throw new NotSupportedException("TransactionItem with no Put, Delete or Update not supported");
        }

        private static string ToConditionExpressionValuesString(
            TransactWriteItem transactionItem)
        {
            if (transactionItem.ConditionCheck != null)
            {
                return string.Join(" ", transactionItem.ConditionCheck.ExpressionAttributeValues.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            if (transactionItem.Put != null)
            {
                return string.Join(" ", transactionItem.Put.ExpressionAttributeValues.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            if (transactionItem.Delete != null)
            {
                return string.Join(" ", transactionItem.Delete.ExpressionAttributeValues.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            if (transactionItem.Update != null)
            {
                return string.Join(" ", transactionItem.Update.ExpressionAttributeValues.Select(i => $"{i.Key}:{ToString(i.Value)}"));
            }

            throw new NotSupportedException("TransactionItem with no Put, Delete or Update not supported");
        }

        private static string ToString(
            AttributeValue value)
        {
            return value.S;
        }

        private ReturnConsumedCapacity GetReturnConsumedCapacity()
        {
            return options.Value.TrackConsumedCapacity
                ? ReturnConsumedCapacity.TOTAL
                : ReturnConsumedCapacity.NONE;
        }

        private static RDFTripleStoreConsumedCapacity Add(RDFTripleStoreConsumedCapacity a, RDFTripleStoreConsumedCapacity b)
        {
            return new RDFTripleStoreConsumedCapacity(
                a.CapacityUnits + b.CapacityUnits,
                a.ReadCapacityUnits + b.ReadCapacityUnits,
                a.WriteCapacityUnits + b.WriteCapacityUnits);
        }

        private static RDFTripleStoreConsumedCapacity FromConsumedCapacity(List<ConsumedCapacity>? values)
        {
            return (values ?? []).Aggregate(RDFTripleStoreConsumedCapacity.None(), (acc, cur) => Add(acc, FromConsumedCapacity(cur)));
        }

        private static RDFTripleStoreConsumedCapacity FromConsumedCapacity(ConsumedCapacity? value)
        {
            return value == null
                ? RDFTripleStoreConsumedCapacity.None()
                : new RDFTripleStoreConsumedCapacity(value.CapacityUnits, value.ReadCapacityUnits, value.WriteCapacityUnits);
        }

        private async Task<BatchGetItemResponse> BatchGetItemAsync(
            BatchGetItemRequest request, CancellationToken cancellationToken)
        {
            try
            {
                return await client.BatchGetItemAsync(request, cancellationToken);
            }
            catch (InternalServerErrorException ex)
            {
                throw new GraphlessDBInternalServerErrorException(ex.Message, ex);
            }
            catch (ProvisionedThroughputExceededException ex)
            {
                throw new GraphlessDBThroughputExceededException(ex.Message, ex);
            }
            catch (RequestLimitExceededException ex)
            {
                throw new GraphlessDBRequestLimitExceededException(ex.Message, ex);
            }
            catch (ResourceNotFoundException ex)
            {
                throw new GraphlessDBResourceNotFoundException(ex.Message, ex);
            }
        }

        private async Task<BatchWriteItemResponse> BatchWriteItemAsync(
            BatchWriteItemRequest request, CancellationToken cancellationToken)
        {
            try
            {
                return await client.BatchWriteItemAsync(request, cancellationToken);
            }
            catch (InternalServerErrorException ex)
            {
                throw new GraphlessDBInternalServerErrorException(ex.Message, ex);
            }
            catch (ItemCollectionSizeLimitExceededException ex)
            {
                throw new RequestSizeLimitExceededException(ex.Message, ex);
            }
            catch (ProvisionedThroughputExceededException ex)
            {
                throw new GraphlessDBThroughputExceededException(ex.Message, ex);
            }
            catch (RequestLimitExceededException ex)
            {
                throw new GraphlessDBRequestLimitExceededException(ex.Message, ex);
            }
            catch (ResourceNotFoundException ex)
            {
                throw new GraphlessDBResourceNotFoundException(ex.Message, ex);
            }
        }

        private async Task<TransactWriteItemsResponse> TransactWriteItemsAsync(
            TransactWriteItemsRequest request, CancellationToken cancellationToken)
        {
            try
            {
                return await client.TransactWriteItemsAsync(request, cancellationToken);
            }
            catch (IdempotentParameterMismatchException ex)
            {
                throw new GraphlessDBIdempotentRequestMismatchException(ex.Message, ex);
            }
            catch (InternalServerErrorException ex)
            {
                throw new GraphlessDBInternalServerErrorException(ex.Message, ex);
            }
            catch (ProvisionedThroughputExceededException ex)
            {
                throw new GraphlessDBThroughputExceededException(ex.Message, ex);
            }
            catch (RequestLimitExceededException ex)
            {
                throw new GraphlessDBRequestLimitExceededException(ex.Message, ex);
            }
            catch (ResourceNotFoundException ex)
            {
                throw new GraphlessDBResourceNotFoundException(ex.Message, ex);
            }
            catch (TransactionCanceledException ex)
            {
                var cancellationReasons = GetCancellationReasons(ex, request);

                cancellationReasons.ForEach(r => logger.EntityInTransactionCausedCancellation(
                    r.Item2.Code,
                    ToItemString(r.Item1),
                    ToConditionExpressionString(r.Item1),
                    ToConditionExpressionNamesString(r.Item1),
                    ToConditionExpressionValuesString(r.Item1)));

                throw new GraphlessDBConcurrencyException($"Failed to put entities due to out of date nodes and / or edges.", ex);
            }
            catch (TransactionConflictedException ex)
            {
                throw new GraphlessDBConcurrencyException("Failed to put entities as another transaction is changing them.", ex);
            }
            catch (TransactionRolledBackException ex)
            {
                throw new GraphlessDBConcurrencyException("Failed to put entities as another process rolled the transaction back.", ex);
            }
        }

        private async Task<ScanResponse> ScanAsync(
            ScanRequest request, CancellationToken cancellationToken)
        {
            try
            {
                return await client.ScanAsync(request, cancellationToken);
            }
            catch (InternalServerErrorException ex)
            {
                throw new GraphlessDBInternalServerErrorException(ex.Message, ex);
            }
            catch (ProvisionedThroughputExceededException ex)
            {
                throw new GraphlessDBThroughputExceededException(ex.Message, ex);
            }
            catch (RequestLimitExceededException ex)
            {
                throw new GraphlessDBRequestLimitExceededException(ex.Message, ex);
            }
            catch (ResourceNotFoundException ex)
            {
                throw new GraphlessDBResourceNotFoundException(ex.Message, ex);
            }
        }

        private async Task<QueryResponse> QueryAsync(QueryRequest request, CancellationToken cancellationToken)
        {
            try
            {
                return await client.QueryAsync(request, cancellationToken);
            }
            catch (InternalServerErrorException ex)
            {
                throw new GraphlessDBInternalServerErrorException(ex.Message, ex);
            }
            catch (ProvisionedThroughputExceededException ex)
            {
                throw new GraphlessDBThroughputExceededException(ex.Message, ex);
            }
            catch (RequestLimitExceededException ex)
            {
                throw new GraphlessDBRequestLimitExceededException(ex.Message, ex);
            }
            catch (ResourceNotFoundException ex)
            {
                throw new GraphlessDBResourceNotFoundException(ex.Message, ex);
            }
        }
    }
}
