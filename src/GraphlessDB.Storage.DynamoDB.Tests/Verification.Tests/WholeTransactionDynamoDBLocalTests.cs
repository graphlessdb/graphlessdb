/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Storage.Services.Tests;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    public sealed class WholeTransactionDynamoDBLocalTests : WholeTransactionTests
    {
        private static readonly string Prefix = $"whole-{Guid.NewGuid():N}-";

        private static readonly (string Name, string Key)[] Tables =
        [
            ("items", "id"),
            ("named", "name"),
            ("dashed", "a-b"),
            ("transactions", TransactionAttributeName.TXID.Value),
            ("images", ImageAttributeName.ImageId.Value),
        ];

        private static AmazonDynamoDBClient? _client;

        protected override string TablePrefix => Prefix;

        protected override IAmazonDynamoDB DynamoDB
        {
            get
            {
                if (_client == null)
                {
                    Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
                }

                return _client;
            }
        }

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext context)
        {
            _client = DynamoDBLocalGraphTable.TryCreateClient();
            foreach (var (name, key) in _client == null ? [] : Tables)
            {
                await _client!.CreateTableAsync(new CreateTableRequest
                {
                    TableName = Prefix + name,
                    KeySchema = [new KeySchemaElement(key, KeyType.HASH)],
                    AttributeDefinitions = [new AttributeDefinition(key, ScalarAttributeType.S)],
                    BillingMode = BillingMode.PAY_PER_REQUEST,
                });
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            foreach (var (name, _) in _client == null ? [] : Tables)
            {
                await _client!.DeleteTableAsync(Prefix + name);
            }

            _client?.Dispose();
        }

        internal override TransactionClient CreateClient()
        {
            return new TransactionClient(DynamoDB, TablePrefix);
        }
    }
}
