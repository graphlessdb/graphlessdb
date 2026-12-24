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
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using GraphlessDB.Domain.Graph;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services.DynamoDB;
using GraphlessDB.Storage.Services.InMemory;
using GraphlessDB.Verification.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Storage.Services.Tests
{
    /// <summary>
    /// Makes the same random requests to <see cref="InMemoryRDFTripleStore"/> and to the DynamoDB store on DynamoDB
    /// Local, and checks that they respond alike. Skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.
    /// </summary>
    [TestClass]
    public sealed class RDFTripleStoreDynamoDBLocalTests
    {
        private static readonly string Table = $"graph-{Guid.NewGuid():N}";

        private static AmazonDynamoDBClient? _client;

        public static IEnumerable<object[]> Seeds => Enumerable.Range(0, 10).Select(i => new object[] { i });

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext context)
        {
            _client = DynamoDBLocalGraphTable.TryCreateClient();
            if (_client != null)
            {
                await DynamoDBLocalGraphTable.CreateAsync(_client, Table);
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (_client != null)
            {
                await _client.DeleteTableAsync(Table);
                _client.Dispose();
            }
        }

        [TestMethod]
        [DynamicData(nameof(Seeds))]
        public async Task InMemoryStoreBehavesLikeDynamoDBAsync(int seed)
        {
            if (_client == null)
            {
                Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
            }

            await using var provider = new ServiceCollection()
                .AddOptions()
                .AddDynamoDBTransactionsWithDefaultStorage()
                .AddSingleton<IAmazonDynamoDB>(_client)
                .BuildServiceProvider();
            await using var scope = provider.CreateAsyncScope();

            var dynamoDB = new AmazonDynamoDBRDFTripleStore(
                scope.ServiceProvider.GetRequiredService<IOptionsSnapshot<RDFTripleStoreOptions>>(),
                scope.ServiceProvider.GetRequiredService<IAmazonDynamoDBWithTransactions>(),
                new AmazonDynamoDBRDFTripleItemService(),
                new InMemoryRDFTripleStoreConsumedCapacity(),
                NullLogger<AmazonDynamoDBRDFTripleStore>.Instance);

            var options = Options.Create(new GraphOptions { TableName = Table, GraphName = "graph", PartitionCount = 1 });
            var inMemory = new InMemoryRDFTripleStore(options, new InMemoryRDFEventReader(options));

            await StoreComparison.RunAsync(dynamoDB, inMemory, Table, seed, withScans: false);
        }
    }
}
