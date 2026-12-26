/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    /// <summary>
    /// Runs every test in <see cref="DynamoDBTransactionIntegrationTests"/> against DynamoDB Local. They are skipped
    /// unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set. See utils/run-integration-tests.sh.
    /// </summary>
    [TestClass]
    public sealed class DynamoDBLocalTests
    {
        private const string EndpointVariable = "GRAPHLESSDB_DYNAMODB_ENDPOINT";

        private static readonly string s_suffix = Guid.NewGuid().ToString("N");
        private static readonly string s_itemTable = $"items-{s_suffix}";
        private static readonly string s_transactionTable = $"transactions-{s_suffix}";
        private static readonly string s_imageTable = $"images-{s_suffix}";

        private static AmazonDynamoDBClient? s_client;

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext _)
        {
            var endpoint = Environment.GetEnvironmentVariable(EndpointVariable);
            if (string.IsNullOrEmpty(endpoint))
            {
                return;
            }

            // The credentials are not real, so this cannot reach an AWS account
            s_client = new AmazonDynamoDBClient(
                new BasicAWSCredentials("local", "local"),
                new AmazonDynamoDBConfig { ServiceURL = endpoint });

            await CreateTableAsync(s_client, s_itemTable, "Id", "FooAttribute");
            await CreateTableAsync(s_client, s_transactionTable, TransactionAttributeName.TXID.Value);
            await CreateTableAsync(s_client, s_imageTable, ImageAttributeName.ImageId.Value);
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (s_client != null)
            {
                await s_client.DeleteTableAsync(s_itemTable);
                await s_client.DeleteTableAsync(s_transactionTable);
                await s_client.DeleteTableAsync(s_imageTable);
                s_client.Dispose();
            }
        }

        [TestMethod]
        [DynamicData(nameof(IntegrationTestRunner.TestNames), typeof(IntegrationTestRunner))]
        public async Task RunAsync(string name)
        {
            if (s_client == null)
            {
                Assert.Inconclusive($"{EndpointVariable} is not set");
            }

            await IntegrationTestRunner.RunAsync(name, s_client, s_itemTable, s_transactionTable, s_imageTable);
        }

        private static async Task CreateTableAsync(AmazonDynamoDBClient client, string name, string key, string? indexKey = null)
        {
            // Writing a value of the wrong type to an index key is rejected, which FailValidationInApply relies on
            List<GlobalSecondaryIndex> indexes = indexKey == null ? [] :
            [
                new GlobalSecondaryIndex
                {
                    IndexName = $"by-{indexKey}",
                    KeySchema = [new KeySchemaElement(indexKey, KeyType.HASH)],
                    Projection = new Projection { ProjectionType = ProjectionType.KEYS_ONLY },
                }
            ];

            await client.CreateTableAsync(new CreateTableRequest
            {
                TableName = name,
                KeySchema = [new KeySchemaElement(key, KeyType.HASH)],
                AttributeDefinitions = [.. new[] { key, indexKey }.OfType<string>().Select(k => new AttributeDefinition(k, ScalarAttributeType.S))],
                GlobalSecondaryIndexes = indexes,
                BillingMode = BillingMode.PAY_PER_REQUEST,
            });
        }
    }
}
