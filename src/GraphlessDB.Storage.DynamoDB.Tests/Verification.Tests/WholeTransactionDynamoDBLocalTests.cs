/*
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
        private static readonly string s_prefix = $"whole-{Guid.NewGuid():N}-";

        private static readonly (string Name, string Key)[] s_tables =
        [
            ("items", "id"),
            ("named", "name"),
            ("dashed", "a-b"),
            ("transactions", TransactionAttributeName.TXID.Value),
            ("images", ImageAttributeName.ImageId.Value),
        ];

        private static AmazonDynamoDBClient? s_client;

        protected override string TablePrefix => s_prefix;

        protected override IAmazonDynamoDB DynamoDB
        {
            get
            {
                if (s_client == null)
                {
                    Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
                }

                return s_client;
            }
        }

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext _)
        {
            s_client = DynamoDBLocalGraphTable.TryCreateClient();
            foreach (var (name, key) in s_client == null ? [] : s_tables)
            {
                await s_client!.CreateTableAsync(new CreateTableRequest
                {
                    TableName = s_prefix + name,
                    KeySchema = [new KeySchemaElement(key, KeyType.HASH)],
                    AttributeDefinitions = [new AttributeDefinition(key, ScalarAttributeType.S)],
                    BillingMode = BillingMode.PAY_PER_REQUEST,
                });
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            foreach (var (name, _) in s_client == null ? [] : s_tables)
            {
                await s_client!.DeleteTableAsync(s_prefix + name);
            }

            s_client?.Dispose();
        }

        internal override TransactionClient CreateClient()
        {
            return new TransactionClient(DynamoDB, TablePrefix);
        }
    }
}
