/*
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
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Reads at each isolation level while other transactions are part way through, over an in-memory DynamoDB. Bug
    /// numbers refer to src/Verification/BUGS.md.
    /// </summary>
    [TestClass]
    public sealed class ReadProtocolTests
    {
        private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>
            .Empty
            .Add("items", "id")
            .Add("transactions", TransactionAttributeName.TXID.Value)
            .Add("images", ImageAttributeName.ImageId.Value));

        public TestContext TestContext { get; set; } = null!;

        private CancellationToken Token => TestContext.CancellationTokenSource.Token;

        [TestInitialize]
        public void AddItems()
        {
            foreach (var id in new[] { "a", "b" })
            {
                _tables.Write([new RowWrite("items", Key(id), _ => true, _ => new(Key(id))
                {
                    ["value"] = new AttributeValue("old"),
                    ["other"] = new AttributeValue("kept"),
                })]);
            }
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Bug21BatchReadReturnsTheRightItems(bool oneTransaction)
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);
            var idOfB = oneTransaction ? id : await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(idOfB, SetValue("b", "new"), Token);

            // DynamoDB leaves out items that do not exist, and returns the rest in any order
            Assert.AreEqual("a=old,b=old", await BatchReadAsync(reader, null, "missing", "a", "b"));
        }

        [TestMethod]
        public async Task Bug21BatchReadDoesNotNeedTheKeyToBeProjected()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);

            Assert.AreEqual("=old,=old", await BatchReadAsync(reader, "#v", "a", "b"));
        }

        [TestMethod]
        public async Task Bug22TransactReadOfTwoItemsLockedByOneTransaction()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);
            await client.Db.UpdateItemAsync(id, SetValue("b", "new"), Token);

            Assert.AreEqual("a=old,b=old", await TransactReadAsync(reader, IsolationLevel.Committed));
        }

        [TestMethod]
        [DataRow("transactions", false)]
        [DataRow("transactions", true)]
        [DataRow("images", false)]
        public async Task Bug23ReadSucceedsIfTheTransactionFinishesMeanwhile(string finishesBeforeReadOf, bool removed)
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);
            Before(reader, finishesBeforeReadOf, async () =>
            {
                await client.Db.RollbackTransactionAsync(id, Token);
                if (removed)
                {
                    _tables.Write([new RowWrite("transactions", new() { [TransactionAttributeName.TXID.Value] = new(id.Id) }, _ => true, _ => null)]);
                }
            });

            Assert.AreEqual("a=old", await ReadAsync(reader, "a"));
        }

        [TestMethod]
        public async Task Bug24ItemLockedOnlyForReadingCanBeRead()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.GetItemAsync(id, new GetItemRequest { TableName = "items", Key = Key("a") }, Token);

            Assert.AreEqual("a=old", await ReadAsync(reader, "a"));
        }

        [TestMethod]
        public async Task ItemLockedButNotYetWrittenCanBeRead()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            client.Events.OnApplyRequestAsync = (_, _, _) => throw new InvalidOperationException("Crash");
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(
                () => client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token));

            Assert.AreEqual("a=old", await ReadAsync(reader, "a"));
        }

        [TestMethod]
        public async Task Bug25ReadOfALockedItemHonoursTheProjection()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);

            var response = await reader.Db.GetItemAsync(IsolationLevel.Committed, new GetItemRequest
            {
                TableName = "items",
                Key = Key("a"),
                ProjectionExpression = "#v",
                ExpressionAttributeNames = new() { ["#v"] = "value" },
            }, Token);

            Assert.AreEqual("value", string.Join(",", response.Item.Keys));
            Assert.AreEqual("old", response.Item["value"].S);
        }

        [TestMethod]
        public async Task Bug26DeletedItemIsGoneOnceItsTransactionCommits()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);
            await client.Db.DeleteItemAsync(id, new DeleteItemRequest { TableName = "items", Key = Key("b") }, Token);
            Assert.AreEqual("a=old,b=old", await TransactReadAsync(reader, IsolationLevel.Committed));

            // Stop after committing, but before releasing the locks
            client.Events.OnDoCommitBeginAsync = (_, _) => Task.FromResult(true);
            await client.Db.CommitTransactionAsync(id, Token);
            Assert.AreEqual(TransactionState.Committing, await client.StateAsync(id, Token));

            Assert.AreEqual("a=new,", await TransactReadAsync(reader, IsolationLevel.Committed));
            Assert.AreEqual("a=new", await BatchReadAsync(reader, null, "a", "b"));
            Assert.AreEqual("", await ReadAsync(reader, "b"));
        }

        [TestMethod]
        public async Task Bug27TransactReadNeverSeesHalfATransaction()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);
            Before(reader, "transactions", async () =>
            {
                await client.Db.UpdateItemAsync(id, SetValue("b", "new"), Token);
                await client.Db.CommitTransactionAsync(id, Token);
            });

            Assert.AreEqual("a=new,b=new", await TransactReadAsync(reader, IsolationLevel.Committed));
        }

        [TestMethod]
        public async Task Bug28UncommittedTransactReadHidesTransactionDetails()
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token);

            // Locks a key that does not exist, which saves a placeholder
            _tables.Write([new RowWrite("items", Key("b"), _ => true, _ => null)]);
            await client.Db.GetItemAsync(id, new GetItemRequest { TableName = "items", Key = Key("b") }, Token);

            var response = await reader.Db.TransactGetItemsAsync(IsolationLevel.UnCommitted, TransactRequest(), Token);
            CollectionAssert.AreEquivalent(new List<string> { "id", "value", "other" }, response.Responses[0].Item.Keys.ToList());
            Assert.AreEqual(0, response.Responses[1].Item.Count);
        }

        [TestMethod]
        [DataRow(IsolationLevel.Committed)]
        [DataRow(IsolationLevel.UnCommitted)]
        public async Task Bug29PlaceholdersAreLeftOutOfBatchReads(IsolationLevel isolationLevel)
        {
            using var client = new TransactionClient(_tables);
            using var reader = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.GetItemAsync(id, new GetItemRequest { TableName = "items", Key = Key("missing") }, Token);

            var response = await reader.Reads(isolationLevel).BatchGetItemAsync(BatchRequest(null, "missing", "a"), Token);
            Assert.AreEqual("a=old", Show(response.Responses["items"]));
        }

        /// <summary>
        /// Commits or rolls back between every pair of requests the reader makes, with every kind of lock.
        /// </summary>
        [TestMethod]
        public async Task TransactReadIsAllOrNothingWheneverTheTransactionFinishes()
        {
            var operations = new (string Name, string After, Func<TransactionClient, TransactionId, string, Task> RunAsync)[]
            {
                ("get", "old", (c, t, i) => c.Db.GetItemAsync(t, new GetItemRequest { TableName = "items", Key = Key(i) }, Token)),
                ("update", "new", (c, t, i) => c.Db.UpdateItemAsync(t, SetValue(i, "new"), Token)),
                ("delete", "", (c, t, i) => c.Db.DeleteItemAsync(t, new DeleteItemRequest { TableName = "items", Key = Key(i) }, Token)),
            };
            var schedules = 0;
            foreach (var (name, written, runAsync) in operations)
            {
                foreach (var (secondName, secondWritten, runSecondAsync) in operations)
                {
                    foreach (var commit in new[] { false, true })
                    {
                        foreach (var lockSecondLater in new[] { false, true })
                        {
                            foreach (var stopEarly in new[] { false, true })
                            {
                                var interrupted = true;
                                for (var interruptAt = 1; interrupted; interruptAt++)
                                {
                                    // Replaces the items, and with them any locks left by the last schedule
                                    AddItems();
                                    interrupted = false;
                                    using var client = new TransactionClient(_tables);
                                    using var reader = new TransactionClient(_tables);
                                    var id = await client.Db.BeginTransactionAsync(Token);
                                    await runAsync(client, id, "a");
                                    if (!lockSecondLater)
                                    {
                                        await runSecondAsync(client, id, "b");
                                    }

                                    async Task FinishAsync()
                                    {
                                        if (lockSecondLater)
                                        {
                                            await runSecondAsync(client, id, "b");
                                        }

                                        // Leaves the locks in place
                                        client.Events.OnDoCommitBeginAsync = (_, _) => Task.FromResult(stopEarly);
                                        await (commit ? client.Db.CommitTransactionAsync(id, Token) : client.Db.RollbackTransactionAsync(id, Token));
                                    }

                                    var count = 0;
                                    var at = interruptAt;
                                    reader.BeforeRequest = async _ =>
                                    {
                                        if (++count == at)
                                        {
                                            interrupted = true;
                                            await FinishAsync();
                                        }
                                    };

                                    var actual = await TransactReadAsync(reader, IsolationLevel.Committed);
                                    static string Expected(string a, string b)
                                    {
                                        return $"{(string.IsNullOrEmpty(a) ? "" : $"a={a}")},{(string.IsNullOrEmpty(b) ? "" : $"b={b}")}";
                                    }

                                    var before = Expected("old", "old");
                                    var after = commit ? Expected(written, secondWritten) : before;
                                    Assert.IsTrue(
                                        actual == after || (actual == before && interruptAt > 1),
                                        $"{name}, {secondName}, commit {commit}, second later {lockSecondLater}, stop early {stopEarly}, before request {interruptAt}: {actual}");
                                    schedules++;
                                }
                            }
                        }
                    }
                }
            }

            Assert.IsTrue(schedules > 200, $"Only {schedules} schedules");
        }

        [TestMethod]
        public async Task Bug30LateBackupDoesNotSaveAnotherTransactionsValue()
        {
            using var client = new TransactionClient(_tables);
            using var other = new TransactionClient(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);

            // The client stalls between locking the item and backing it up
            var stalled = false;
            client.BeforeRequest = async request =>
            {
                if (request is TransactGetItemsRequest && !stalled && _tables.Read("items", Key("a")).ContainsKey(ItemAttributeName.TXID.Value))
                {
                    stalled = true;
                    await other.Db.RollbackTransactionAsync(id, Token);
                    var next = await other.Db.BeginTransactionAsync(Token);
                    await other.Db.UpdateItemAsync(next, SetValue("a", "newer"), Token);
                    await other.Db.CommitTransactionAsync(next, Token);
                }
            };
            await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(
                () => client.Db.UpdateItemAsync(id, SetValue("a", "new"), Token));

            Assert.IsTrue(stalled);
            Assert.AreEqual(0, _tables.ReadAll("images").Count);
        }

        private static void Before(TransactionClient client, string readOfTable, Func<Task> action)
        {
            client.BeforeRequest = async request =>
            {
                if (request is GetItemRequest get && get.TableName == readOfTable)
                {
                    client.BeforeRequest = _ => Task.CompletedTask;
                    await action();
                }
            };
        }

        private async Task<string> ReadAsync(TransactionClient reader, string id)
        {
            var response = await reader.Db.GetItemAsync(
                IsolationLevel.Committed, new GetItemRequest { TableName = "items", Key = Key(id) }, Token);
            return Show([response.Item]);
        }

        private async Task<string> BatchReadAsync(TransactionClient reader, string? projection, params string[] ids)
        {
            var response = await reader.Reads(IsolationLevel.Committed).BatchGetItemAsync(BatchRequest(projection, ids), Token);
            return Show(response.Responses["items"].OrderBy(i => i.TryGetValue("id", out var id) ? id.S : ""));
        }

        private async Task<string> TransactReadAsync(TransactionClient reader, IsolationLevel isolationLevel)
        {
            var response = await reader.Db.TransactGetItemsAsync(isolationLevel, TransactRequest(), Token);
            return Show(response.Responses.Select(r => r.Item));
        }

        private static BatchGetItemRequest BatchRequest(string? projection, params string[] ids)
        {
            return new BatchGetItemRequest
            {
                RequestItems = new()
                {
                    ["items"] = new KeysAndAttributes
                    {
                        Keys = [.. ids.Select(Key)],
                        ProjectionExpression = projection,
                        ExpressionAttributeNames = projection == null ? [] : new() { ["#v"] = "value" },
                    }
                }
            };
        }

        private static TransactGetItemsRequest TransactRequest()
        {
            return new TransactGetItemsRequest
            {
                TransactItems = [
                    new TransactGetItem { Get = new Get { TableName = "items", Key = Key("a") } },
                    new TransactGetItem { Get = new Get { TableName = "items", Key = Key("b") } },
                ]
            };
        }

        private static string Show(IEnumerable<Dictionary<string, AttributeValue>> items)
        {
            return string.Join(",", items.Select(i =>
                i.Count == 0 ? "" : $"{(i.TryGetValue("id", out var id) ? id.S : "")}={i["value"].S}"));
        }

        private static Dictionary<string, AttributeValue> Key(string id)
        {
            return new() { ["id"] = new AttributeValue(id) };
        }

        private static UpdateItemRequest SetValue(string id, string value)
        {
            return new UpdateItemRequest
            {
                TableName = "items",
                Key = Key(id),
                UpdateExpression = "SET #value = :value",
                ExpressionAttributeNames = new() { ["#value"] = "value" },
                ExpressionAttributeValues = new() { [":value"] = new AttributeValue(value) },
            };
        }
    }
}
