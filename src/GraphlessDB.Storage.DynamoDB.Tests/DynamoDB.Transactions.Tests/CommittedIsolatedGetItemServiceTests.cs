/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    [TestClass]
    public sealed class CommittedIsolatedGetItemServiceTests
    {
        private const string TableName = "TestTable";

        private sealed class MockAmazonDynamoDB(
            Func<GetItemRequest, CancellationToken, Task<GetItemResponse>>? getItemAsync = null,
            Func<BatchGetItemRequest, CancellationToken, Task<BatchGetItemResponse>>? batchGetItemAsync = null,
            Func<TransactGetItemsRequest, CancellationToken, Task<TransactGetItemsResponse>>? transactGetItemsAsync = null) : IAmazonDynamoDB
        {
            private readonly Func<GetItemRequest, CancellationToken, Task<GetItemResponse>>? _getItemAsync = getItemAsync;
            private readonly Func<BatchGetItemRequest, CancellationToken, Task<BatchGetItemResponse>>? _batchGetItemAsync = batchGetItemAsync;
            private readonly Func<TransactGetItemsRequest, CancellationToken, Task<TransactGetItemsResponse>>? _transactGetItemsAsync = transactGetItemsAsync;

            public Task<GetItemResponse> GetItemAsync(GetItemRequest request, CancellationToken cancellationToken = default)
            {
                return _getItemAsync?.Invoke(request, cancellationToken)
                    ?? Task.FromResult(new GetItemResponse { Item = [] });
            }

            public Task<BatchGetItemResponse> BatchGetItemAsync(BatchGetItemRequest request, CancellationToken cancellationToken = default)
            {
                return _batchGetItemAsync?.Invoke(request, cancellationToken)
                    ?? Task.FromResult(new BatchGetItemResponse { Responses = [] });
            }

            public Task<TransactGetItemsResponse> TransactGetItemsAsync(TransactGetItemsRequest request, CancellationToken cancellationToken = default)
            {
                return _transactGetItemsAsync?.Invoke(request, cancellationToken)
                    ?? Task.FromResult(new TransactGetItemsResponse { Responses = [] });
            }

            public void Dispose() { }
            public Amazon.Runtime.IClientConfig Config => throw new NotImplementedException();
            public Task<BatchWriteItemResponse> BatchWriteItemAsync(Dictionary<string, List<WriteRequest>> requestItems, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<BatchWriteItemResponse> BatchWriteItemAsync(BatchWriteItemRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<CreateBackupResponse> CreateBackupAsync(CreateBackupRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<CreateGlobalTableResponse> CreateGlobalTableAsync(CreateGlobalTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<CreateTableResponse> CreateTableAsync(string tableName, List<KeySchemaElement> keySchema, List<AttributeDefinition> attributeDefinitions, ProvisionedThroughput provisionedThroughput, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<CreateTableResponse> CreateTableAsync(CreateTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteBackupResponse> DeleteBackupAsync(DeleteBackupRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteItemResponse> DeleteItemAsync(string tableName, Dictionary<string, AttributeValue> key, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteItemResponse> DeleteItemAsync(string tableName, Dictionary<string, AttributeValue> key, ReturnValue returnValues, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteItemResponse> DeleteItemAsync(DeleteItemRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteTableResponse> DeleteTableAsync(string tableName, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteTableResponse> DeleteTableAsync(DeleteTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeBackupResponse> DescribeBackupAsync(DescribeBackupRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeContinuousBackupsResponse> DescribeContinuousBackupsAsync(DescribeContinuousBackupsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeContributorInsightsResponse> DescribeContributorInsightsAsync(DescribeContributorInsightsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeEndpointsResponse> DescribeEndpointsAsync(DescribeEndpointsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeExportResponse> DescribeExportAsync(DescribeExportRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeGlobalTableResponse> DescribeGlobalTableAsync(DescribeGlobalTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeGlobalTableSettingsResponse> DescribeGlobalTableSettingsAsync(DescribeGlobalTableSettingsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeKinesisStreamingDestinationResponse> DescribeKinesisStreamingDestinationAsync(DescribeKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeLimitsResponse> DescribeLimitsAsync(DescribeLimitsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeTableResponse> DescribeTableAsync(string tableName, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeTableResponse> DescribeTableAsync(DescribeTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeTableReplicaAutoScalingResponse> DescribeTableReplicaAutoScalingAsync(DescribeTableReplicaAutoScalingRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeTimeToLiveResponse> DescribeTimeToLiveAsync(string tableName, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeTimeToLiveResponse> DescribeTimeToLiveAsync(DescribeTimeToLiveRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DisableKinesisStreamingDestinationResponse> DisableKinesisStreamingDestinationAsync(DisableKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<EnableKinesisStreamingDestinationResponse> EnableKinesisStreamingDestinationAsync(EnableKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ExecuteStatementResponse> ExecuteStatementAsync(ExecuteStatementRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ExecuteTransactionResponse> ExecuteTransactionAsync(ExecuteTransactionRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ExportTableToPointInTimeResponse> ExportTableToPointInTimeAsync(ExportTableToPointInTimeRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Amazon.DynamoDBv2.Model.IDynamoDBv2PaginatorFactory Paginators => throw new NotImplementedException();
            public Task<PutItemResponse> PutItemAsync(string tableName, Dictionary<string, AttributeValue> item, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<PutItemResponse> PutItemAsync(string tableName, Dictionary<string, AttributeValue> item, ReturnValue returnValues, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<PutItemResponse> PutItemAsync(PutItemRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<QueryResponse> QueryAsync(QueryRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<RestoreTableFromBackupResponse> RestoreTableFromBackupAsync(RestoreTableFromBackupRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<RestoreTableToPointInTimeResponse> RestoreTableToPointInTimeAsync(RestoreTableToPointInTimeRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ScanResponse> ScanAsync(string tableName, List<string> attributesToGet, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ScanResponse> ScanAsync(string tableName, Dictionary<string, Condition> scanFilter, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ScanResponse> ScanAsync(string tableName, List<string> attributesToGet, Dictionary<string, Condition> scanFilter, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ScanResponse> ScanAsync(ScanRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<TransactWriteItemsResponse> TransactWriteItemsAsync(TransactWriteItemsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateContinuousBackupsResponse> UpdateContinuousBackupsAsync(UpdateContinuousBackupsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateContributorInsightsResponse> UpdateContributorInsightsAsync(UpdateContributorInsightsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateGlobalTableResponse> UpdateGlobalTableAsync(UpdateGlobalTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateGlobalTableSettingsResponse> UpdateGlobalTableSettingsAsync(UpdateGlobalTableSettingsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateItemResponse> UpdateItemAsync(string tableName, Dictionary<string, AttributeValue> key, Dictionary<string, AttributeValueUpdate> attributeUpdates, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateItemResponse> UpdateItemAsync(string tableName, Dictionary<string, AttributeValue> key, Dictionary<string, AttributeValueUpdate> attributeUpdates, ReturnValue returnValues, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateItemResponse> UpdateItemAsync(UpdateItemRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateTableResponse> UpdateTableAsync(string tableName, ProvisionedThroughput provisionedThroughput, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateTableResponse> UpdateTableAsync(UpdateTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateTableReplicaAutoScalingResponse> UpdateTableReplicaAutoScalingAsync(UpdateTableReplicaAutoScalingRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateTimeToLiveResponse> UpdateTimeToLiveAsync(UpdateTimeToLiveRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListBackupsResponse> ListBackupsAsync(ListBackupsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListContributorInsightsResponse> ListContributorInsightsAsync(ListContributorInsightsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListExportsResponse> ListExportsAsync(ListExportsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListGlobalTablesResponse> ListGlobalTablesAsync(ListGlobalTablesRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListTablesResponse> ListTablesAsync(CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListTablesResponse> ListTablesAsync(string exclusiveStartTableName, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListTablesResponse> ListTablesAsync(string exclusiveStartTableName, int limit, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListTablesResponse> ListTablesAsync(int limit, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListTablesResponse> ListTablesAsync(ListTablesRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListTagsOfResourceResponse> ListTagsOfResourceAsync(ListTagsOfResourceRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<TagResourceResponse> TagResourceAsync(TagResourceRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UntagResourceResponse> UntagResourceAsync(UntagResourceRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DescribeImportResponse> DescribeImportAsync(DescribeImportRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ImportTableResponse> ImportTableAsync(ImportTableRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<ListImportsResponse> ListImportsAsync(ListImportsRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Amazon.Runtime.Endpoints.IEndpointProvider EndpointProvider => throw new NotImplementedException();
            public Task DetermineServiceOperationEndpointAsync(Amazon.Runtime.AmazonWebServiceRequest request)
            {
                throw new NotImplementedException();
            }

            public Task<BatchExecuteStatementResponse> BatchExecuteStatementAsync(BatchExecuteStatementRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<BatchGetItemResponse> BatchGetItemAsync(Dictionary<string, KeysAndAttributes> requestItems, ReturnConsumedCapacity returnConsumedCapacity, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<BatchGetItemResponse> BatchGetItemAsync(Dictionary<string, KeysAndAttributes> requestItems, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<DeleteResourcePolicyResponse> DeleteResourcePolicyAsync(DeleteResourcePolicyRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<GetItemResponse> GetItemAsync(string tableName, Dictionary<string, AttributeValue> key, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<GetItemResponse> GetItemAsync(string tableName, Dictionary<string, AttributeValue> key, bool consistentRead, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<GetResourcePolicyResponse> GetResourcePolicyAsync(GetResourcePolicyRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<PutResourcePolicyResponse> PutResourcePolicyAsync(PutResourcePolicyRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Task<UpdateKinesisStreamingDestinationResponse> UpdateKinesisStreamingDestinationAsync(UpdateKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
            {
                throw new NotImplementedException();
            }

            public Amazon.Runtime.Endpoints.Endpoint DetermineServiceOperationEndpoint(Amazon.Runtime.AmazonWebServiceRequest request)
            {
                throw new NotImplementedException();
            }
        }

        private sealed class MockTransactionStore(
            Func<TransactionId, bool, CancellationToken, Task<Transaction>>? getAsync = null) : ITransactionStore
        {
            public ConditionCheck GetActiveCheck(TransactionId id)
            {
                throw new System.NotImplementedException();
            }

            private readonly Func<TransactionId, bool, CancellationToken, Task<Transaction>>? _getAsync = getAsync;

            public Task<Transaction> GetAsync(TransactionId id, bool forceFetch, CancellationToken cancellationToken)
            {
                return _getAsync?.Invoke(id, forceFetch, cancellationToken)
                    ?? Task.FromResult(new Transaction(id.Id, TransactionState.Committed, 1, DateTime.UtcNow, []));
            }

            public Task<ImmutableList<Transaction>> ListAsync(int limit, Func<Transaction, bool> predicate, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Dictionary<string, AttributeValue> GetKey(TransactionId id)
            {
                throw new NotImplementedException();
            }

            public Task<bool> ContainsAsync(TransactionId id, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task AddAsync(Transaction transaction, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<Transaction> UpdateAsync(Transaction transaction, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<Transaction> AppendRequestAsync(Transaction transaction, AmazonDynamoDBRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task RemoveAsync(TransactionId id, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }
        }

        private sealed class MockVersionedItemStore(
            Func<Dictionary<string, AttributeValue>, Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>>? getItemRecordAndTransactionState = null) : IVersionedItemStore
        {
            private readonly Func<Dictionary<string, AttributeValue>, Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>>? _getItemRecordAndTransactionState = getItemRecordAndTransactionState;

            public Tuple<Dictionary<string, AttributeValue>, TransactionStateValue> GetItemRecordAndTransactionState(Dictionary<string, AttributeValue> item)
            {
                return _getItemRecordAndTransactionState?.Invoke(item)
                    ?? new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                        item,
                        new TransactionStateValue(true, null, null, false, false));
            }

            public ItemResponseAndTransactionState<ItemRecord> GetItemRecordAndTransactionState(ItemKey itemKey, Dictionary<string, AttributeValue> item)
            {
                throw new NotImplementedException();
            }

            public Task<ImmutableList<ItemRecord>> GetItemsToBackupAsync(TransactionId id, AmazonDynamoDBRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<ImmutableDictionary<ItemKey, ItemTransactionState>> AcquireLocksAsync(Transaction transaction, AmazonDynamoDBRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<Amazon.Runtime.AmazonWebServiceResponse> ApplyRequestAsync(ApplyRequestRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task ReleaseLocksAsync(Transaction transaction, bool rollback, ImmutableDictionary<ItemKey, ItemRecord> rollbackImagesByKey, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task ReleaseLocksAsync(TransactionId id, TransactionId owningTransactionId, ImmutableList<ItemKey> itemKeys, bool rollback, ImmutableDictionary<ItemKey, ItemTransactionState> itemTransactionStatesByKey, ImmutableDictionary<ItemKey, ItemRecord> rollbackImagesByKey, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }
        }

        private sealed class MockItemImageStore(
            Func<TransactionVersion, CancellationToken, Task<ImmutableList<ItemRecord>>>? getItemImagesAsync = null) : IItemImageStore
        {
            private readonly Func<TransactionVersion, CancellationToken, Task<ImmutableList<ItemRecord>>>? _getItemImagesAsync = getItemImagesAsync;

            public Task<ImmutableList<ItemRecord>> GetItemImagesAsync(TransactionVersion transactionVersion, CancellationToken cancellationToken)
            {
                return _getItemImagesAsync?.Invoke(transactionVersion, cancellationToken)
                    ?? Task.FromResult(ImmutableList<ItemRecord>.Empty);
            }

            public Dictionary<string, AttributeValue> GetKey(TransactionVersion transactionVersion)
            {
                throw new NotImplementedException();
            }

            public Task<ImmutableList<TransactionVersion>> GetTransactionVersions(TransactionId id, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task AddItemImagesAsync(TransactionVersion transactionVersion, ImmutableList<ItemRecord> items, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task DeleteItemImagesAsync(TransactionVersion transactionVersion, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }
        }

        private sealed class MockRequestService(
            Func<Transaction, CancellationToken, Task<ImmutableList<LockedItemRequestAction>>>? getItemRequestActionsAsync = null) : IRequestService
        {
            private readonly Func<Transaction, CancellationToken, Task<ImmutableList<LockedItemRequestAction>>>? _getItemRequestActionsAsync = getItemRequestActionsAsync;

            public Task<ImmutableList<LockedItemRequestAction>> GetItemRequestActionsAsync(Transaction transaction, CancellationToken cancellationToken)
            {
                return _getItemRequestActionsAsync?.Invoke(transaction, cancellationToken)
                    ?? Task.FromResult(ImmutableList<LockedItemRequestAction>.Empty);
            }

            public Task<ImmutableList<ItemRequestDetail>> GetItemRequestDetailsAsync(AmazonDynamoDBRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }
        }

        private static Dictionary<string, AttributeValue> CreateKey(string id)
        {
            return new Dictionary<string, AttributeValue>
            {
                { "Id", AttributeValueFactory.CreateS(id) }
            };
        }

        private static Dictionary<string, AttributeValue> CreateItem(string id, string value)
        {
            return new Dictionary<string, AttributeValue>
            {
                { "Id", AttributeValueFactory.CreateS(id) },
                { "Value", AttributeValueFactory.CreateS(value) }
            };
        }

        [TestMethod]
        public async Task GetItemAsyncReturnsItemWithoutTransaction()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
            Assert.AreEqual(2, response.Item.Count);
            Assert.IsTrue(response.Item.ContainsKey("Id"));
            Assert.IsTrue(response.Item.ContainsKey("Value"));
        }

        [TestMethod]
        public async Task GetItemAsyncWithConsistentReadPassesConsistentReadToClient()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            bool? capturedConsistentRead = null;

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) =>
                {
                    capturedConsistentRead = request.ConsistentRead;
                    return Task.FromResult(new GetItemResponse { Item = item });
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key,
                ConsistentRead = true
            };

            await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsTrue(capturedConsistentRead.HasValue);
            Assert.IsTrue(capturedConsistentRead.Value);
        }

        [TestMethod]
        public async Task GetItemAsyncWithProjectionExpressionAddsItemAttributeNames()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            string? capturedProjectionExpression = null;
            Dictionary<string, string>? capturedExpressionAttributeNames = null;

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) =>
                {
                    capturedProjectionExpression = request.ProjectionExpression;
                    capturedExpressionAttributeNames = request.ExpressionAttributeNames;
                    return Task.FromResult(new GetItemResponse { Item = item });
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key,
                ProjectionExpression = "#name",
                ExpressionAttributeNames = new Dictionary<string, string> { { "#name", "Value" } }
            };

            await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(capturedProjectionExpression);
            Assert.IsNotNull(capturedExpressionAttributeNames);
            Assert.IsTrue(capturedProjectionExpression.Contains("#_TxId", StringComparison.Ordinal));
            Assert.IsTrue(capturedProjectionExpression.Contains("#_TxD", StringComparison.Ordinal));
            Assert.IsTrue(capturedProjectionExpression.Contains("#_TxT", StringComparison.Ordinal));
            Assert.IsTrue(capturedProjectionExpression.Contains("#_TxA", StringComparison.Ordinal));
            Assert.IsTrue(capturedExpressionAttributeNames.ContainsKey("#_TxId"));
            Assert.IsTrue(capturedExpressionAttributeNames.ContainsKey("#name"));
        }

        [TestMethod]
        public async Task BatchGetItemAsyncReturnsItemsWithoutTransactions()
        {
            var key1 = CreateKey("test-id-1");
            var key2 = CreateKey("test-id-2");
            var item1 = CreateItem("test-id-1", "value-1");
            var item2 = CreateItem("test-id-2", "value-2");

            var mockClient = new MockAmazonDynamoDB(
                batchGetItemAsync: (request, ct) =>
                {
                    var response = new BatchGetItemResponse
                    {
                        Responses = new Dictionary<string, List<Dictionary<string, AttributeValue>>>
                        {
                            { TableName, new List<Dictionary<string, AttributeValue>> { item1, item2 } }
                        }
                    };
                    return Task.FromResult(response);
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new BatchGetItemRequest
            {
                RequestItems = new Dictionary<string, KeysAndAttributes>
                {
                    {
                        TableName,
                        new KeysAndAttributes
                        {
                            Keys = [key1, key2]
                        }
                    }
                }
            };

            var response = await service.BatchGetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Responses);
            Assert.AreEqual(1, response.Responses.Count);
            Assert.IsTrue(response.Responses.ContainsKey(TableName));
            Assert.AreEqual(2, response.Responses[TableName].Count);
        }

        [TestMethod]
        public async Task TransactGetItemsAsyncReturnsItemsWithoutTransactions()
        {
            var key1 = CreateKey("test-id-1");
            var item1 = CreateItem("test-id-1", "value-1");

            var mockClient = new MockAmazonDynamoDB(
                transactGetItemsAsync: (request, ct) =>
                {
                    var response = new TransactGetItemsResponse
                    {
                        Responses =
                        [
                            new() { Item = item1 }
                        ]
                    };
                    return Task.FromResult(response);
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new TransactGetItemsRequest
            {
                TransactItems =
                [
                    new() {
                        Get = new Get
                        {
                            TableName = TableName,
                            Key = key1
                        }
                    }
                ]
            };

            var response = await service.TransactGetItemsAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Responses);
            Assert.AreEqual(1, response.Responses.Count);
        }

        [TestMethod]
        public async Task GetItemAsyncWithCommittedTransactionReturnsItem()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Committed, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, transactionId, null, false, true)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
        }

        [TestMethod]
        public async Task GetItemAsyncWithCommittingTransactionReturnsItem()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Committing, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, transactionId, null, false, true)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
        }

        [TestMethod]
        public async Task GetItemAsyncWithTransientItemReturnsEmptyItem()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Active, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, transactionId, null, true, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
            Assert.AreEqual(0, response.Item.Count);
        }

        [TestMethod]
        public async Task BatchGetItemAsyncWithProjectionExpressionAddsItemAttributeNames()
        {
            var key1 = CreateKey("test-id-1");
            var item1 = CreateItem("test-id-1", "value-1");
            KeysAndAttributes? capturedKeysAndAttributes = null;

            var mockClient = new MockAmazonDynamoDB(
                batchGetItemAsync: (request, ct) =>
                {
                    capturedKeysAndAttributes = request.RequestItems[TableName];
                    var response = new BatchGetItemResponse
                    {
                        Responses = new Dictionary<string, List<Dictionary<string, AttributeValue>>>
                        {
                            { TableName, new List<Dictionary<string, AttributeValue>> { item1 } }
                        }
                    };
                    return Task.FromResult(response);
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new BatchGetItemRequest
            {
                RequestItems = new Dictionary<string, KeysAndAttributes>
                {
                    {
                        TableName,
                        new KeysAndAttributes
                        {
                            Keys = [key1],
                            ProjectionExpression = "#name",
                            ExpressionAttributeNames = new Dictionary<string, string> { { "#name", "Value" } }
                        }
                    }
                }
            };

            await service.BatchGetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(capturedKeysAndAttributes);
            Assert.IsNotNull(capturedKeysAndAttributes.ProjectionExpression);
            Assert.IsTrue(capturedKeysAndAttributes.ProjectionExpression.Contains("#_TxId", StringComparison.Ordinal));
        }

        [TestMethod]
        public async Task TransactGetItemsAsyncWithProjectionExpressionAddsItemAttributeNames()
        {
            var key1 = CreateKey("test-id-1");
            var item1 = CreateItem("test-id-1", "value-1");
            Get? capturedGet = null;

            var mockClient = new MockAmazonDynamoDB(
                transactGetItemsAsync: (request, ct) =>
                {
                    capturedGet = request.TransactItems[0].Get;
                    var response = new TransactGetItemsResponse
                    {
                        Responses =
                        [
                            new() { Item = item1 }
                        ]
                    };
                    return Task.FromResult(response);
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new TransactGetItemsRequest
            {
                TransactItems =
                [
                    new() {
                        Get = new Get
                        {
                            TableName = TableName,
                            Key = key1,
                            ProjectionExpression = "#name",
                            ExpressionAttributeNames = new Dictionary<string, string> { { "#name", "Value" } }
                        }
                    }
                ]
            };

            await service.TransactGetItemsAsync(request, CancellationToken.None);

            Assert.IsNotNull(capturedGet);
            Assert.IsNotNull(capturedGet.ProjectionExpression);
            Assert.IsTrue(capturedGet.ProjectionExpression.Contains("#_TxId", StringComparison.Ordinal));
        }

        [TestMethod]
        public async Task GetItemAsyncWithActiveTransactionAndDeleteRequestReturnsItemRecord()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";
            var itemKey = ItemKey.Create(TableName, key.ToImmutableDictionary());

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Active, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    item,
                    new TransactionStateValue(true, transactionId, null, false, false)));

            var mockRequestService = new MockRequestService(
                getItemRequestActionsAsync: (tx, ct) =>
                {
                    var lockedAction = new LockedItemRequestAction(itemKey, 1, RequestAction.Delete);
                    return Task.FromResult(ImmutableList.Create(lockedAction));
                });

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                new MockItemImageStore(),
                mockRequestService);

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
            Assert.AreEqual(2, response.Item.Count);
        }

        [TestMethod]
        public async Task BatchGetItemAsyncPassesUnprocessedKeys()
        {
            var key1 = CreateKey("test-id-1");
            var item1 = CreateItem("test-id-1", "value-1");
            var unprocessedKey = CreateKey("unprocessed-id");

            var mockClient = new MockAmazonDynamoDB(
                batchGetItemAsync: (request, ct) =>
                {
                    var response = new BatchGetItemResponse
                    {
                        Responses = new Dictionary<string, List<Dictionary<string, AttributeValue>>>
                        {
                            { TableName, new List<Dictionary<string, AttributeValue>> { item1 } }
                        },
                        UnprocessedKeys = new Dictionary<string, KeysAndAttributes>
                        {
                            { TableName, new KeysAndAttributes { Keys = [unprocessedKey] } }
                        }
                    };
                    return Task.FromResult(response);
                });

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    i,
                    new TransactionStateValue(true, null, null, false, false)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new BatchGetItemRequest
            {
                RequestItems = new Dictionary<string, KeysAndAttributes>
                {
                    { TableName, new KeysAndAttributes { Keys = [key1] } }
                }
            };

            var response = await service.BatchGetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.UnprocessedKeys);
            Assert.AreEqual(1, response.UnprocessedKeys.Count);
            Assert.IsTrue(response.UnprocessedKeys.ContainsKey(TableName));
        }

        [TestMethod]
        public async Task BatchGetItemAsyncReturnsUnprocessedKeysAsRequested()
        {
            // DynamoDB returns the unprocessed part of the request it was sent
            var client = new MockAmazonDynamoDB(
                batchGetItemAsync: (request, ct) => Task.FromResult(new BatchGetItemResponse
                {
                    Responses = new Dictionary<string, List<Dictionary<string, AttributeValue>>> { { TableName, [] } },
                    UnprocessedKeys = request.RequestItems,
                }));
            var service = new CommittedIsolatedGetItemService(
                client, new MockTransactionStore(), new MockVersionedItemStore(), new MockItemImageStore(), new MockRequestService());
            var keysAndAttributes = new KeysAndAttributes
            {
                Keys = [CreateKey("test-id-1")],
                ProjectionExpression = "#v",
                ExpressionAttributeNames = new Dictionary<string, string> { { "#v", "Value" } },
            };
            var request = new BatchGetItemRequest { RequestItems = new() { { TableName, keysAndAttributes } } };

            var response = await service.BatchGetItemAsync(request, CancellationToken.None);

            var unprocessed = response.UnprocessedKeys[TableName];
            Assert.AreEqual("#v", unprocessed.ProjectionExpression);
            Assert.AreEqual("#v", string.Join(",", unprocessed.ExpressionAttributeNames.Keys));
            Assert.AreEqual("test-id-1", unprocessed.Keys.Single()["Id"].S);
        }

        [TestMethod]
        public async Task GetItemAsyncWithActiveTransactionAndPutRequestReturnsItemImage()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";
            var itemKey = ItemKey.Create(TableName, key.ToImmutableDictionary());

            var itemImageAttributes = new Dictionary<string, ImmutableAttributeValue>
            {
                { "Id", ImmutableAttributeValue.Create(AttributeValueFactory.CreateS("test-id")) },
                { "Value", ImmutableAttributeValue.Create(AttributeValueFactory.CreateS("old-value")) }
            };
            var itemImage = new ItemRecord(itemKey, itemImageAttributes.ToImmutableDictionary());

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Active, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    item,
                    new TransactionStateValue(true, transactionId, null, false, true)));

            var mockRequestService = new MockRequestService(
                getItemRequestActionsAsync: (tx, ct) =>
                {
                    var lockedAction = new LockedItemRequestAction(itemKey, 1, RequestAction.Put);
                    return Task.FromResult(ImmutableList.Create(lockedAction));
                });

            var mockItemImageStore = new MockItemImageStore(
                getItemImagesAsync: (tv, ct) =>
                {
                    return Task.FromResult(ImmutableList.Create(itemImage));
                });

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                mockItemImageStore,
                mockRequestService);

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
            Assert.AreEqual(2, response.Item.Count);
            Assert.AreEqual("test-id", response.Item["Id"].S);
            Assert.AreEqual("old-value", response.Item["Value"].S);
        }

        [TestMethod]
        [ExpectedException(typeof(TransactionException))]
        public async Task GetItemAsyncWithAppliedButActiveTransactionThrowsException()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";
            var itemKey = ItemKey.Create(TableName, key.ToImmutableDictionary());

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Active, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    item,
                    new TransactionStateValue(true, transactionId, null, false, true)));

            var mockRequestService = new MockRequestService(
                getItemRequestActionsAsync: (tx, ct) => Task.FromResult(ImmutableList<LockedItemRequestAction>.Empty.Add(
                    new LockedItemRequestAction(itemKey, 1, RequestAction.Put))));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                new MockItemImageStore(),
                mockRequestService);

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            await service.GetItemAsync(request, CancellationToken.None);
        }

        [TestMethod]
        public async Task GetItemAsyncWithUnappliedTransactionReturnsItem()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");
            var transactionId = "tx-123";
            var itemKey = ItemKey.Create(TableName, key.ToImmutableDictionary());

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockTransactionStore = new MockTransactionStore(
                getAsync: (id, forceFetch, ct) =>
                    Task.FromResult(new Transaction(id.Id, TransactionState.Active, 1, DateTime.UtcNow, [])));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    item,
                    new TransactionStateValue(true, transactionId, null, false, false)));

            var mockRequestService = new MockRequestService(
                getItemRequestActionsAsync: (tx, ct) => Task.FromResult(ImmutableList<LockedItemRequestAction>.Empty.Add(
                    new LockedItemRequestAction(itemKey, 1, RequestAction.Put))));

            var itemImages = ImmutableList<ItemRecord>.Empty.Add(
                new ItemRecord(itemKey, ImmutableDictionary<string, ImmutableAttributeValue>.Empty
                    .Add("Id", new ImmutableAttributeValue("test-id", null, null, null, null, null, null))
                    .Add("Value", new ImmutableAttributeValue("test-value", null, null, null, null, null, null))));

            var mockItemImageStore = new MockItemImageStore(
                getItemImagesAsync: (tv, ct) => Task.FromResult(itemImages));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                mockTransactionStore,
                mockVersionedItemStore,
                mockItemImageStore,
                mockRequestService);

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
            Assert.AreEqual(2, response.Item.Count);
        }

        [TestMethod]
        public async Task GetItemAsyncWithAppliedItemButNoTransactionIdReturnsItem()
        {
            var key = CreateKey("test-id");
            var item = CreateItem("test-id", "test-value");

            var mockClient = new MockAmazonDynamoDB(
                getItemAsync: (request, ct) => Task.FromResult(new GetItemResponse { Item = item }));

            var mockVersionedItemStore = new MockVersionedItemStore(
                getItemRecordAndTransactionState: (i) => new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                    item,
                    new TransactionStateValue(true, null, null, false, true)));

            var service = new CommittedIsolatedGetItemService(
                mockClient,
                new MockTransactionStore(),
                mockVersionedItemStore,
                new MockItemImageStore(),
                new MockRequestService());

            var request = new GetItemRequest
            {
                TableName = TableName,
                Key = key
            };

            var response = await service.GetItemAsync(request, CancellationToken.None);

            Assert.IsNotNull(response);
            Assert.IsNotNull(response.Item);
            Assert.AreEqual(2, response.Item.Count);
        }

    }
}
