/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Immutable;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    public sealed class WholeTransactionInMemoryTests : WholeTransactionTests
    {
        private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>
            .Empty
            .Add("items", "id")
            .Add("named", "name")
            .Add("dashed", "a-b")
            .Add("transactions", TransactionAttributeName.TXID.Value)
            .Add("images", ImageAttributeName.ImageId.Value));

        private IAmazonDynamoDB? _dynamoDB;

        protected override IAmazonDynamoDB DynamoDB => _dynamoDB ??= InMemoryDynamoDB.Create(_tables, _ => Task.CompletedTask);

        protected override string TablePrefix => string.Empty;

        // The in-memory DynamoDB always reads consistently and ignores tokens, so these look at the requests
        [TestMethod]
        public async Task Bug47ReadsInATransactionAreConsistent()
        {
            using var client = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            GetItemRequest? sent = null;
            client.BeforeRequest = r =>
            {
                sent = r is GetItemRequest { TableName: "items" } get ? get : sent;
                return Task.CompletedTask;
            };

            await client.Db.GetItemAsync(id, new GetItemRequest { TableName = "items", Key = new() { ["id"] = new("a") } }, Token);

            Assert.IsTrue(sent?.ConsistentRead);
        }

        [TestMethod]
        public async Task Bug43QuickTransactionKeepsItsToken()
        {
            using var client = new TransactionClient(_tables);
            string? token = null;
            client.BeforeRequest = r =>
            {
                token = (r as TransactWriteItemsRequest)?.ClientRequestToken ?? token;
                return Task.CompletedTask;
            };

            await client.Db.TransactWriteItemsAsync(new TransactWriteItemsRequest
            {
                ClientRequestToken = "token",
                TransactItems = [new() { Put = new Put { TableName = "items", Item = new() { ["id"] = new("a") } } }],
            }, Token);

            Assert.AreEqual("token", token);
        }

        internal override TransactionClient CreateClient()
        {
            return new TransactionClient(DynamoDB, TablePrefix);
        }
    }
}
