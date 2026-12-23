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
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Transactions.Internal.Tests
{
    [TestClass]
    public sealed class AmazonDynamoDBWithTransactionsValidateAppendRequestTests
    {
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.NonPublicMethods | DynamicallyAccessedMemberTypes.PublicConstructors)]
        private static readonly Type AmazonDynamoDBWithTransactionsType = typeof(AmazonDynamoDBWithTransactions);

        private sealed class IdKeyService : IAmazonDynamoDBKeyService
        {
            public Task<ImmutableDictionary<string, AttributeValue>> CreateKeyMapAsync(string tableName, ImmutableDictionary<string, AttributeValue> item, CancellationToken cancellationToken)
            {
                return Task.FromResult(item.Where(i => i.Key == "id").ToImmutableDictionary());
            }
        }

        private sealed class MockOptionsSnapshot<T> : IOptionsSnapshot<T> where T : class, new()
        {
            public MockOptionsSnapshot(T value)
            {
                Value = value;
            }

            public T Value { get; }
            public T Get(string? name) => Value;
        }

        private static AmazonDynamoDBWithTransactions CreateService()
        {
            var options = new AmazonDynamoDBOptions
            {
                TransactionStaleDuration = TimeSpan.FromMinutes(5),
                QuickTransactionsEnabled = false,
                TransactWriteItemCountMaxValue = 100,
                TransactGetItemCountMaxValue = 100
            };

            var optionsSnapshot = new MockOptionsSnapshot<AmazonDynamoDBOptions>(options);

            var constructor = AmazonDynamoDBWithTransactionsType.GetConstructor(
                BindingFlags.Public | BindingFlags.Instance,
                null,
                new[]
                {
                    typeof(IOptionsSnapshot<AmazonDynamoDBOptions>),
                    typeof(IAmazonDynamoDB),
                    typeof(IIsolatedGetItemService<UnCommittedIsolationLevelServiceType>),
                    typeof(IIsolatedGetItemService<CommittedIsolationLevelServiceType>),
                    typeof(ITransactionStore),
                    typeof(IVersionedItemStore),
                    typeof(IItemImageStore),
                    typeof(IRequestService),
                    typeof(ITransactionServiceEvents),
                    typeof(IFullyAppliedRequestService)
                },
                null);

            Assert.IsNotNull(constructor, "Constructor not found");

            var instance = constructor.Invoke(new object?[]
            {
                optionsSnapshot,
                null!,
                null!,
                null!,
                null!,
                null!,
                null!,
                new RequestService(new IdKeyService()),
                null!,
                null!
            });

            return (AmazonDynamoDBWithTransactions)instance;
        }

        private static async Task CallValidateAppendRequestAsync(
            AmazonDynamoDBWithTransactions service,
            Transaction transaction,
            AmazonDynamoDBRequest request)
        {
            var method = AmazonDynamoDBWithTransactionsType.GetMethod(
                "ValidateAppendRequestAsync",
                BindingFlags.NonPublic | BindingFlags.Instance);

            Assert.IsNotNull(method, "ValidateAppendRequestAsync method not found");

            var task = (Task)method.Invoke(service, new object[] { transaction, request, CancellationToken.None })!;
            await task;
        }

        private static ItemKey CreateItemKey(string tableName, string partitionKeyValue)
        {
            var key = new Dictionary<string, AttributeValue>
            {
                { "id", new AttributeValue { S = partitionKeyValue } }
            }.ToImmutableDictionary();

            return ItemKey.Create(tableName, key);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncMultipleGetRequestsToSameItemSucceeds()
        {
            var service = CreateService();

            var existingGetRequest = new GetItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingGetRequest)));

            var newGetRequest = new GetItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newGetRequest);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncUpgradeGetToWriteRequestSucceeds()
        {
            var service = CreateService();

            var existingGetRequest = new GetItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingGetRequest)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newPutRequest);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncInvalidPreviousRequestPatternThrowsException()
        {
            var service = CreateService();

            var existingPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };
            var existingUpdateRequest = new UpdateItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(
                    RequestRecord.Create(0, existingPutRequest),
                    RequestRecord.Create(1, existingUpdateRequest)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() =>
                CallValidateAppendRequestAsync(service, transaction, newPutRequest));
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncNewGetRequestAlwaysSucceeds()
        {
            var service = CreateService();

            var existingPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingPutRequest)));

            var newGetRequest = new GetItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newGetRequest);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncWriteRequestForNewItemSucceeds()
        {
            var service = CreateService();

            var existingPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingPutRequest)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-c" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newPutRequest);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncDuplicateWriteRequestsThrowsDuplicateRequestException()
        {
            var service = CreateService();

            var existingPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingPutRequest)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await Assert.ThrowsExceptionAsync<DuplicateRequestException>(() =>
                CallValidateAppendRequestAsync(service, transaction, newPutRequest));
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncWriteAfterWriteThrowsDuplicateRequestException()
        {
            var service = CreateService();

            var existingUpdateRequest = new UpdateItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingUpdateRequest)));

            var newDeleteRequest = new DeleteItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await Assert.ThrowsExceptionAsync<DuplicateRequestException>(() =>
                CallValidateAppendRequestAsync(service, transaction, newDeleteRequest));
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncPutAfterDeleteThrowsDuplicateRequestException()
        {
            var service = CreateService();

            var existingDeleteRequest = new DeleteItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingDeleteRequest)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await Assert.ThrowsExceptionAsync<DuplicateRequestException>(() =>
                CallValidateAppendRequestAsync(service, transaction, newPutRequest));
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncComplexTransactionWithMultipleItemsValidatesCorrectly()
        {
            var service = CreateService();

            var existingGetRequest = new GetItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };
            var existingPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-b" } } }
            };
            var existingUpdateRequest = new UpdateItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-c" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(
                    RequestRecord.Create(0, existingGetRequest),
                    RequestRecord.Create(1, existingPutRequest),
                    RequestRecord.Create(2, existingUpdateRequest)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newPutRequest);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncMultipleRequestsForDifferentItemsSucceeds()
        {
            var service = CreateService();

            var existingPutRequestA = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };
            var existingPutRequestB = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-b" } } }
            };
            var existingPutRequestC = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-c" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(
                    RequestRecord.Create(0, existingPutRequestA),
                    RequestRecord.Create(1, existingPutRequestB),
                    RequestRecord.Create(2, existingPutRequestC)));

            var newPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-d" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newPutRequest);
        }

        [TestMethod]
        public async Task ValidateAppendRequestAsyncGetAfterWriteSucceeds()
        {
            var service = CreateService();

            var existingPutRequest = new PutItemRequest
            {
                TableName = "TestTable",
                Item = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            var transaction = new Transaction(
                "test-id",
                TransactionState.Active,
                1,
                DateTime.UtcNow,
                ImmutableList.Create(RequestRecord.Create(0, existingPutRequest)));

            var newGetRequest = new GetItemRequest
            {
                TableName = "TestTable",
                Key = new Dictionary<string, AttributeValue> { { "id", new AttributeValue { S = "item-a" } } }
            };

            await CallValidateAppendRequestAsync(service, transaction, newGetRequest);
        }
    }
}
