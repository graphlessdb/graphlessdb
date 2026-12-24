/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Replays on the library what TLC found in Transactions.tla and Progress.tla. A batch size of 2 makes a write of
    /// three items too large for one DynamoDB transaction. As each lock is taken with a check of the transaction, it
    /// locks them one at a time. Bug numbers refer to src/Verification/BUGS.md.
    /// </summary>
    [TestClass]
    public sealed class TransactionProgressTests
    {
        private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>
            .Empty
            .Add("items", "id")
            .Add("transactions", TransactionAttributeName.TXID.Value)
            .Add("images", ImageAttributeName.ImageId.Value));

        public TestContext TestContext { get; set; } = null!;

        private CancellationToken Token => TestContext.CancellationTokenSource.Token;

        [TestMethod]
        [DataRow(1)]
        [DataRow(int.MaxValue)]
        public async Task Bug122CommittedWriteIsNotReportedAsFailed(int busy)
        {
            using var client = new TransactionClient(_tables, batchSize: 2);
            client.BeforeRequest = r => IsRelease(r) && busy-- > 0 ? throw Busy(((TransactWriteItemsRequest)r).TransactItems.Count) : Task.CompletedTask;

            await client.Db.TransactWriteItemsAsync(Write("a", "b", "c"), Token);

            using var reader = new TransactionClient(_tables);
            foreach (var id in new[] { "a", "b", "c" })
            {
                Assert.AreEqual("new", await ReadAsync(reader, id));
            }

            if (busy <= 0)
            {
                // It tried again, rather than leaving the items locked
                Assert.IsFalse(_tables.ReadAll("items").Any(i => i.ContainsKey(ItemAttributeName.TXID.Value)));
            }

            await FinishEverythingAsync();
        }

        [TestMethod]
        public async Task Bug122CommittedReadIsNotReportedAsFailed()
        {
            await PutAsync("a", "b", "c");
            using var client = new TransactionClient(_tables, batchSize: 2);
            client.BeforeRequest = r => IsRelease(r) ? throw Busy(((TransactWriteItemsRequest)r).TransactItems.Count) : Task.CompletedTask;

            var response = await client.Db.TransactGetItemsAsync(Get("c", "a", "b"), Token);

            Assert.AreEqual("c,a,b", string.Join(",", response.Responses.Select(r => r.Item["id"].S)));
            await FinishEverythingAsync();
        }

        [TestMethod]
        public async Task Bug122RolledBackWriteReportsWhyItFailed()
        {
            using var client = new TransactionClient(_tables, batchSize: 2);
            client.BeforeRequest = r => IsRelease(r) ? throw Busy(1) : Task.CompletedTask;
            var request = Write("a", "b", "c");
            request.TransactItems.ForEach(i => i.Put.ConditionExpression = "attribute_exists(id)");

            var ex = await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.TransactWriteItemsAsync(request, Token));

            Assert.IsTrue(ex.CancellationReasons.Any(r => r.Code == "ConditionalCheckFailed"));
            await FinishEverythingAsync();
            Assert.AreEqual(0, _tables.ReadAll("items").Count);
        }

        [TestMethod]
        public async Task Bug122CommittedWriteIsNotReportedAsFailedIfTheResponseIsLost()
        {
            using var client = new TransactionClient(_tables, batchSize: 2);
            var network = InMemoryDynamoDB.Create(_tables, _ => Task.CompletedTask);
            client.BeforeRequest = async r =>
            {
                if (r is UpdateItemRequest { TableName: "transactions" } update
                    && update.ExpressionAttributeValues.Any(v => v.Value.S == DefaultTransactionStore.StateCommitted))
                {
                    client.BeforeRequest = _ => Task.CompletedTask;
                    await network.UpdateItemAsync(update, Token);
                    throw new HttpRequestException("The response was lost");
                }
            };

            await client.Db.TransactWriteItemsAsync(Write("a", "b", "c"), Token);

            using var reader = new TransactionClient(_tables);
            Assert.AreEqual("new", await ReadAsync(reader, "a"));
            await FinishEverythingAsync();
        }

        [TestMethod]
        public async Task HousekeepingReportsWhatItCannotFinish()
        {
            using var client = new TransactionClient(_tables, batchSize: 2);
            client.BeforeRequest = r => IsRelease(r) ? throw Busy(1) : Task.CompletedTask;
            await client.Db.TransactWriteItemsAsync(Write("a", "b", "c"), Token);

            var response = await RunHouseKeepingAsync(client);

            Assert.IsInstanceOfType<TransactionCanceledException>(response.Items.Single().Error);
            await FinishEverythingAsync();
        }

        [TestMethod]
        public async Task Bug123CommittedWriteIsNotReportedAsFailedIfAnotherProcessRemovesIt()
        {
            using var client = new TransactionClient(_tables, batchSize: 2);
            using var housekeeper = new TransactionClient(_tables);
            client.BeforeRequest = async r =>
            {
                if (r is DeleteItemRequest { TableName: "images" })
                {
                    client.BeforeRequest = _ => Task.CompletedTask;
                    await RunHouseKeepingAsync(housekeeper); // Finishes it
                    await RunHouseKeepingAsync(housekeeper); // Removes it
                }
            };

            await client.Db.TransactWriteItemsAsync(Write("a", "b", "c"), Token);

            Assert.AreEqual(3, _tables.ReadAll("items").Count(i => i["v"].S == "new"));
            Assert.AreEqual(0, _tables.ReadAll("transactions").Count);
        }

        [TestMethod]
        public async Task Bug124LargeWritesToTheSameItemsDoNotBlockEachOtherForEver()
        {
            // Each client makes one request in turn, which is what makes them keep getting in each other's way
            var waiting = new ConcurrentQueue<TaskCompletionSource>();
            var clients = Enumerable.Range(0, 2).Select(_ => new TransactionClient(_tables, batchSize: 2)).ToList();
            clients.ForEach(c => c.BeforeRequest = _ =>
            {
                var turn = new TaskCompletionSource();
                waiting.Enqueue(turn);
                return turn.Task;
            });

            var writes = new[] { RetryAsync(clients[0], "a", "b", "c"), RetryAsync(clients[1], "c", "b", "a") };
            var both = Task.WhenAll(writes);
            while (!both.IsCompleted)
            {
                if (waiting.TryDequeue(out var turn))
                {
                    turn.SetResult();
                }
                else
                {
                    await Task.Yield();
                }
            }

            Assert.IsTrue((await both).All(succeeded => succeeded));
            clients.ForEach(c => c.Dispose());
        }

        [TestMethod]
        public async Task Bug124LargeReadsLockInTheSameOrderAsWrites()
        {
            await PutAsync("a", "b", "c");
            using var client = new TransactionClient(_tables, batchSize: 2);
            var locked = new List<string>();
            client.BeforeRequest = r =>
            {
                if (r is TransactWriteItemsRequest write && write.TransactItems.Any(i => i.ConditionCheck?.TableName == "transactions"))
                {
                    locked.AddRange(write.TransactItems.Where(i => i.Update != null).Select(i => i.Update.Key["id"].S));
                }

                return Task.CompletedTask;
            };

            var response = await client.Db.TransactGetItemsAsync(Get("c", "a", "b"), Token);

            Assert.AreEqual("a,b,c", string.Join(",", locked));
            Assert.AreEqual("c,a,b", string.Join(",", response.Responses.Select(r => r.Item["id"].S)));
        }

        [TestMethod]
        [DataRow(IsolationLevel.Committed)]
        [DataRow(IsolationLevel.UnCommitted)]
        public async Task Bug125ReadsWaitForItemsBeingWritten(IsolationLevel isolationLevel)
        {
            await PutAsync("a");
            using var client = new TransactionClient(_tables);
            var busy = 2;
            client.BeforeRequest = r => r is TransactGetItemsRequest && busy-- > 0 ? throw Busy(1) : Task.CompletedTask;

            var response = await client.Db.TransactGetItemsAsync(isolationLevel, Get("a"), Token);

            Assert.AreEqual("a", response.Responses.Single().Item["id"].S);
        }

        [TestMethod]
        public async Task Bug126FinishingATransactionUpdatesItsDate()
        {
            using var client = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.TransactWriteItemsAsync(id, Write("a"), Token);
            await Task.Delay(20, Token);
            var before = DateTime.UtcNow;

            await client.Db.CommitTransactionAsync(id, Token);

            Assert.IsTrue((await client.GetAsync(id, Token)).LastUpdateDateTime >= before);
        }

        private async Task<bool> RetryAsync(TransactionClient client, params string[] ids)
        {
            for (var attempt = 0; attempt < 30; attempt++)
            {
                try
                {
                    await client.Db.TransactWriteItemsAsync(Write(ids), Token);
                    return true;
                }
                catch (TransactionConflictedException)
                {
                    // Try again
                }
            }

            return false;
        }

        private async Task FinishEverythingAsync()
        {
            using var housekeeper = new TransactionClient(_tables);
            var response = await RunHouseKeepingAsync(housekeeper);
            Assert.IsTrue(response.Items.All(i => i.Error == null));
            Assert.IsFalse(_tables.ReadAll("items").Any(i => i.ContainsKey(ItemAttributeName.TXID.Value)));
        }

        private Task<RunHouseKeepingResponse> RunHouseKeepingAsync(TransactionClient client)
        {
            return client.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(100, TimeSpan.Zero, TimeSpan.Zero), Token);
        }

        private async Task<string> ReadAsync(TransactionClient client, string id)
        {
            var request = new GetItemRequest { TableName = "items", Key = Key(id) };
            return (await client.Db.GetItemAsync(IsolationLevel.Committed, request, Token)).Item["v"].S;
        }

        private async Task PutAsync(params string[] ids)
        {
            using var client = new TransactionClient(_tables);
            await client.Db.TransactWriteItemsAsync(Write(ids), Token);
        }

        // Locks are released by writes to items that do not check the transaction, once the items have been written
        private static bool IsRelease(object request)
        {
            return request is TransactWriteItemsRequest write
                && write.TransactItems.All(i => i.Update?.TableName == "items" || i.Delete?.TableName == "items" || i.Put?.TableName == "items")
                && write.TransactItems.Any(i => i.Delete != null || i.Update?.UpdateExpression.Contains("REMOVE", StringComparison.Ordinal) == true);
        }

        // What DynamoDB answers when another request is writing to the same item
        private static TransactionCanceledException Busy(int count)
        {
            return new TransactionCanceledException("Transaction cancelled, please refer cancellation reasons for specific reasons [TransactionConflict]")
            {
                CancellationReasons = Enumerable
                    .Range(0, count)
                    .Select(i => new CancellationReason { Code = i == 0 ? "TransactionConflict" : "None", Message = "Transaction is ongoing for the item" })
                    .ToList()
            };
        }

        private static TransactWriteItemsRequest Write(params string[] ids)
        {
            return new TransactWriteItemsRequest
            {
                TransactItems = ids
                    .Select(id => new TransactWriteItem { Put = new Put { TableName = "items", Item = new() { ["id"] = new(id), ["v"] = new("new") } } })
                    .ToList()
            };
        }

        private static TransactGetItemsRequest Get(params string[] ids)
        {
            return new TransactGetItemsRequest
            {
                TransactItems = ids.Select(id => new TransactGetItem { Get = new Get { TableName = "items", Key = Key(id) } }).ToList()
            };
        }

        private static Dictionary<string, AttributeValue> Key(string id)
        {
            return new() { ["id"] = new(id) };
        }
    }
}
