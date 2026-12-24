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
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.InMemory;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Storage.Services.Tests
{
    /// <summary>
    /// Runs the graph contract tests against DynamoDB Local. They are skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.
    /// </summary>
    [TestClass]
    public sealed class GraphContractDynamoDBLocalTests : GraphContractTests
    {
        // This store is slower
        protected override int RandomGraphCount => 20;

        private static readonly string TransactionTable = $"transactions-{Guid.NewGuid():N}";
        private static readonly string ImageTable = $"images-{Guid.NewGuid():N}";

        private static AmazonDynamoDBClient? _client;

        private readonly string _table = $"graph-{Guid.NewGuid():N}";

        protected override string TableName => _table;

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext context)
        {
            _client = DynamoDBLocalGraphTable.TryCreateClient();
            if (_client != null)
            {
                await CreateTableAsync(_client, TransactionTable, TransactionAttributeName.TXID.Value);
                await CreateTableAsync(_client, ImageTable, ImageAttributeName.ImageId.Value);
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (_client != null)
            {
                await _client.DeleteTableAsync(TransactionTable);
                await _client.DeleteTableAsync(ImageTable);
                _client.Dispose();
            }
        }

        [TestInitialize]
        public async Task TestInitializeAsync()
        {
            if (_client == null)
            {
                Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
            }

            await DynamoDBLocalGraphTable.CreateAsync(_client, _table);
        }

        [TestCleanup]
        public async Task TestCleanupAsync()
        {
            if (_client != null)
            {
                await _client.DeleteTableAsync(_table);
            }
        }

        protected override IServiceCollection ConfigureGraphDBServices(IServiceCollection services)
        {
            return services
                .AddGraphlessDBWithDynamoDB()
                // Not used by these tests, and needs a graph schema
                .RemoveAll<IRDFTripleIntegrityChecker>()
                .AddGraphlessDBGraphOptions(o => o.TableName = _table)
                .AddDynamoDBTransactionsWithDefaultStorage()
                .Configure<TransactionStoreOptions>(o => o.TransactionTableName = TransactionTable)
                .Configure<ItemImageStoreOptions>(o => o.ItemImageTableName = ImageTable)
                .AddSingleton<IAmazonDynamoDB>(_client!)
                .AddSingleton<IRDFTripleStoreConsumedCapacity, InMemoryRDFTripleStoreConsumedCapacity>()
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                .AddSingleton<IGraphEventService, EmptyGraphDBEventService>();
        }

        private static async Task CreateTableAsync(AmazonDynamoDBClient client, string name, string key)
        {
            await client.CreateTableAsync(new CreateTableRequest
            {
                TableName = name,
                KeySchema = [new KeySchemaElement(key, KeyType.HASH)],
                AttributeDefinitions = [new AttributeDefinition(key, ScalarAttributeType.S)],
                BillingMode = BillingMode.PAY_PER_REQUEST,
            });
        }
    }
}
