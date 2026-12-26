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
using GraphlessDB.DynamoDB.Storage.Services.Tests;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.DynamoDB;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.
    /// </summary>
    [TestClass]
    public sealed class StoreContractDynamoDBLocalTests : StoreContractTests, IDisposable
    {
        private static AmazonDynamoDBClient? s_client;

        private readonly ServiceProvider? _provider;
        private readonly IServiceScope? _scope;
        private readonly AmazonDynamoDBRDFTripleStore? _store;

        public StoreContractDynamoDBLocalTests()
        {
            if (s_client == null)
            {
                return;
            }

            _provider = new ServiceCollection()
                .AddOptions()
                .AddDynamoDBTransactionsWithDefaultStorage()
                .AddSingleton<IAmazonDynamoDB>(s_client)
                .BuildServiceProvider();
            _scope = _provider.CreateScope();
            _store = new AmazonDynamoDBRDFTripleStore(
                _scope.ServiceProvider.GetRequiredService<IOptionsSnapshot<RDFTripleStoreOptions>>(),
                _scope.ServiceProvider.GetRequiredService<IAmazonDynamoDBWithTransactions>(),
                new AmazonDynamoDBRDFTripleItemService(),
                new InMemoryRDFTripleStoreConsumedCapacity(),
                NullLogger<AmazonDynamoDBRDFTripleStore>.Instance);
        }

        private protected override IRDFTripleStore Store => _store!;

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext _)
        {
            s_client = DynamoDBLocalGraphTable.TryCreateClient();
            if (s_client != null)
            {
                await DynamoDBLocalGraphTable.CreateAsync(s_client, Table);
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (s_client != null)
            {
                await s_client.DeleteTableAsync(Table);
                s_client.Dispose();
            }
        }

        [TestInitialize]
        public void TestInitialize()
        {
            if (s_client == null)
            {
                Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
            }
        }

        public void Dispose()
        {
            _scope?.Dispose();
            _provider?.Dispose();
        }

        [TestMethod]
        [DataRow("ab", 1, "a:True,b:False")]
        [DataRow("xab", 1, "a:True,b:False")]
        [DataRow("axb", 1, "a:True,b:False")]
        [DataRow("axx", 1, "a:False")]
        [DataRow("xxx", 2, ":False")]
        [DataRow("xxabxc", 2, "ab:True,c:False")]
        public async Task Bug57PlaceholdersAreNotCounted(string rows, int limit, string expected)
        {
            // An x is an item that does not exist, but which a transaction has locked
            foreach (var (row, i) in rows.Select((c, i) => (c, i)))
            {
                var key = KeyOf($"p{i}{row}");
                var item = new Dictionary<string, AttributeValue> { ["Subject"] = new(key.Subject), ["Predicate"] = new(key.Predicate), ["Partition"] = new(key.Subject) };
                if (row == 'x')
                {
                    item.Add(ItemAttributeName.TRANSIENT.Value, new("1"));
                }
                else
                {
                    item.Add("Object", new("value"));
                }

                await s_client!.PutItemAsync(new PutItemRequest { TableName = Table, Item = item });
            }

            var pages = new List<string>();
            RDFTripleKey? start = null;
            for (var hasNextPage = true; hasNextPage;)
            {
                var response = await Store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, KeyOf("p").Subject, "p", start, true, limit, true, true), Token);
                hasNextPage = response.HasNextPage;
                pages.Add($"{string.Concat(response.Items.Select(i => i.Predicate[^1]))}:{hasNextPage}");
                start = hasNextPage ? response.Items[^1].AsKey() : null;
            }

            Assert.AreEqual(expected, string.Join(",", pages));
        }

        [TestMethod]
        public async Task Bug57PageIsFullEvenIfTheItemsAreLarge()
        {
            // DynamoDB returns at most 1 MB at a time
            var value = new string('x', 300_000);
            foreach (var predicate in new[] { "a", "b", "c", "d", "e" })
            {
                await WriteAsync(Add(predicate, value));
            }

            var response = await Store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, KeyOf("a").Subject, string.Empty, null, true, 5, true, true), Token);
            Assert.AreEqual("abcde:False", $"{string.Concat(response.Items.Select(i => i.Predicate))}:{response.HasNextPage}");
        }
    }
}
