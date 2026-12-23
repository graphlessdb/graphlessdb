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
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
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

        private static readonly string Suffix = Guid.NewGuid().ToString("N");
        private static readonly string ItemTable = $"items-{Suffix}";
        private static readonly string TransactionTable = $"transactions-{Suffix}";
        private static readonly string ImageTable = $"images-{Suffix}";

        private static AmazonDynamoDBClient? _client;

        public static IEnumerable<object[]> TestNames => typeof(DynamoDBTransactionIntegrationTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Where(IsTest)
            .Select(m => new object[] { m.Name });

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext context)
        {
            var endpoint = Environment.GetEnvironmentVariable(EndpointVariable);
            if (string.IsNullOrEmpty(endpoint))
            {
                return;
            }

            // The credentials are not real, so this cannot reach an AWS account
            _client = new AmazonDynamoDBClient(
                new BasicAWSCredentials("local", "local"),
                new AmazonDynamoDBConfig { ServiceURL = endpoint });

            await CreateTableAsync(_client, ItemTable, "Id", "FooAttribute");
            await CreateTableAsync(_client, TransactionTable, TransactionAttributeName.TXID.Value);
            await CreateTableAsync(_client, ImageTable, ImageAttributeName.ImageId.Value);
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (_client != null)
            {
                await _client.DeleteTableAsync(ItemTable);
                await _client.DeleteTableAsync(TransactionTable);
                await _client.DeleteTableAsync(ImageTable);
                _client.Dispose();
            }
        }

        [TestMethod]
        public void FindsTheIntegrationTests()
        {
            Assert.IsTrue(TestNames.Count() >= 60);
        }

        [TestMethod]
        [DynamicData(nameof(TestNames))]
        public async Task RunAsync(string name)
        {
            if (_client == null)
            {
                Assert.Inconclusive($"{EndpointVariable} is not set");
            }

            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await using var provider = new ServiceCollection()
                .AddDynamoDBTransactionsWithDefaultStorage()
                // The tests expect conflicts to be resolved at once, not after the other transaction has gone stale
                .Configure<AmazonDynamoDBOptions>(o => o.TransactionStaleDuration = TimeSpan.Zero)
                .Configure<TransactionStoreOptions>(o => o.TransactionTableName = TransactionTable)
                .Configure<ItemImageStoreOptions>(o => o.ItemImageTableName = ImageTable)
                .Configure<FailingAmazonDynamoDBOptions>(_ => { })
                .AddSingleton<ITestDynamoDBService, TestDynamoDBService>()
                .AddSingleton<IAmazonDynamoDB>(p => new FailingAmazonDynamoDB(
                    p.GetRequiredService<IOptions<FailingAmazonDynamoDBOptions>>(), _client))
                .AddScoped<TestAssertService>()
                .BuildServiceProvider();

            var test = typeof(DynamoDBTransactionIntegrationTests).GetMethod(name)!;
            await (Task)test.Invoke(new DynamoDBTransactionIntegrationTests(), [provider, cancellation.Token])!;
        }

        private static bool IsTest(MethodInfo method)
        {
            return method.GetParameters().Select(p => p.ParameterType)
                .SequenceEqual([typeof(ServiceProvider), typeof(CancellationToken)]);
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

        private sealed class TestDynamoDBService : ITestDynamoDBService
        {
            public string GetTableName()
            {
                return ItemTable;
            }

            public ImmutableDictionary<string, AttributeValue> NewKey()
            {
                return ImmutableDictionary<string, AttributeValue>.Empty
                    .Add("Id", new AttributeValue(Guid.NewGuid().ToString("N")));
            }
        }
    }
}
