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
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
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

        [TestMethod]
        [DataRow("put")]
        [DataRow("update")]
        [DataRow("delete")]
        [DataRow("write")]
        public async Task Bug136LosingTheLockIsNotReportedAsAFailedCondition(string kind)
        {
            using var client = new TransactionClient(_tables);
            using var other = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);

            // The client stalls just before it applies the request
            client.Events.OnApplyRequestAsync = (_, _, _) => other.Db.RollbackTransactionAsync(id, Token);
            var key = new Dictionary<string, AttributeValue> { ["id"] = new("a") };
            var old = new Dictionary<string, AttributeValue> { [":old"] = new("old") };
            const string Condition = "v = :old";
            Func<Task> write = kind switch
            {
                "put" => () => client.Db.PutItemAsync(id, new() { TableName = "items", Item = key, ConditionExpression = Condition, ExpressionAttributeValues = old }, Token),
                "update" => () => client.Db.UpdateItemAsync(id, new() { TableName = "items", Key = key, UpdateExpression = "SET n = :old", ConditionExpression = Condition, ExpressionAttributeValues = old }, Token),
                "delete" => () => client.Db.DeleteItemAsync(id, new() { TableName = "items", Key = key, ConditionExpression = Condition, ExpressionAttributeValues = old }, Token),
                _ => () => client.Db.TransactWriteItemsAsync(
                    id, new() { TransactItems = [new() { Delete = new() { TableName = "items", Key = key, ConditionExpression = Condition, ExpressionAttributeValues = old } }] }, Token),
            };

            await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(write);
        }

        [TestMethod]
        public async Task Bug137DeleteIsNotLostWhenAnotherProcessCommitsMeanwhile()
        {
            using var client = new TransactionClient(_tables);
            using var other = new TransactionClient(_tables);
            using var housekeeper = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);

            // Another process commits while the client is locking the item, and neither can tidy up because the item is busy
            var isBusy = false;
            Task Busy(object r)
            {
                return isBusy && r is TransactGetItemsRequest
                    ? throw new TransactionCanceledException("Busy") { CancellationReasons = [new() { Code = "TransactionConflict" }] }
                    : Task.CompletedTask;
            }

            client.BeforeRequest = Busy;
            other.BeforeRequest = Busy;
            client.Events.OnBackupItemImagesAsync = async (_, _) =>
            {
                other.Events.OnDoCommitBeginAsync = (_, _) =>
                {
                    isBusy = true;
                    return Task.FromResult(false);
                };
                await other.Db.CommitTransactionAsync(id, Token);
            };

            await Assert.ThrowsExceptionAsync<TransactionCommittedException>(
                () => client.Db.DeleteItemAsync(id, new() { TableName = "items", Key = new() { ["id"] = new("a") } }, Token));

            isBusy = false;
            await housekeeper.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(10, TimeSpan.Zero, TimeSpan.Zero), Token);
            Assert.AreEqual(0, _tables.Read("items", new() { ["id"] = new("a") }).Count, "The transaction committed, so the item is deleted");
        }

        internal override TransactionClient CreateClient()
        {
            return new TransactionClient(DynamoDB, TablePrefix);
        }
    }
}
