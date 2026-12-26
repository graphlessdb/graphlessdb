/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Whole transactions, with requests of every kind. Run both on the in-memory DynamoDB and on DynamoDB Local, so that
    /// a bug found on one is known to exist on the other. Bug numbers refer to src/Verification/BUGS.md.
    /// </summary>
    public abstract class WholeTransactionTests
    {
        private static readonly string[] s_conditionValues = ["old", "x"];

        public TestContext TestContext { get; set; } = null!;

        protected CancellationToken Token => TestContext.CancellationTokenSource.Token;

        /// <summary>The database itself, without transactions.</summary>
        protected abstract IAmazonDynamoDB DynamoDB { get; }

        protected abstract string TablePrefix { get; }

        private string Items => TablePrefix + "items";

        internal abstract TransactionClient CreateClient();

        [TestInitialize]
        public async Task AddItemsAsync()
        {
            foreach (var id in new[] { "a", "b" })
            {
                await PutRawAsync(Items, new(Key(id)) { ["v"] = new("old"), ["n"] = new() { N = "1" }, ["extra"] = new("kept") });
            }

            await DynamoDB.DeleteItemAsync(new DeleteItemRequest { TableName = Items, Key = Key("c") }, Token);
        }

        [TestMethod]
        public async Task Bug31AnotherProcessAppliesEveryRequestBeforeCommitting()
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);
            client.Events.OnApplyRequestAsync = (_, _, _) => throw new InvalidOperationException("Crash");
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.Db.UpdateItemAsync(id, SetV("b", "new"), Token));

            await other.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual("new", await ReadVAsync("a"));
            Assert.AreEqual("new", await ReadVAsync("b"));
        }

        [TestMethod]
        public async Task Bug32SecondWriteToAnItemIsRefusedAndCanBeRolledBack()
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.GetItemAsync(id, new GetItemRequest { TableName = Items, Key = Key("a") }, Token);
            await client.Db.UpdateItemAsync(id, SetV("b", "new"), Token);

            await Assert.ThrowsExceptionAsync<DuplicateRequestException>(
                () => client.Db.TransactWriteItemsAsync(id, Write(Update("a", "newer"), Update("b", "newer")), Token));

            await client.Db.RollbackTransactionAsync(id, Token);
            Assert.AreEqual("old", await ReadVAsync("a"));
            Assert.AreEqual("old", await ReadVAsync("b"));
        }

        [TestMethod]
        public async Task Bug32TwoWritesToAnItemInOneRequestAreRefusedAndCanBeRolledBack()
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);

            await Assert.ThrowsExceptionAsync<DuplicateRequestException>(
                () => client.Db.TransactWriteItemsAsync(id, Write(Update("b", "new"), Update("b", "newer")), Token));

            await client.Db.RollbackTransactionAsync(id, Token);
            Assert.AreEqual("old", await ReadVAsync("a"));
        }

        [TestMethod]
        public async Task Bug33TransactionCanContinueAfterReadingItsOwnWrite()
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);
            var read = await client.Db.GetItemAsync(id, new GetItemRequest { TableName = Items, Key = Key("a") }, Token);
            Assert.AreEqual("new", read.Item["v"].S);

            await client.Db.UpdateItemAsync(id, SetV("b", "new"), Token);
            await client.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual("new", await ReadVAsync("a"));
            Assert.AreEqual("new", await ReadVAsync("b"));
        }

        [TestMethod]
        public async Task Bug34RollbackRestoresEveryTypeOfValue()
        {
            var original = ItemOfEveryType("a");
            await PutRawAsync(Items, original);
            using var client = CreateClient();
            using var reader = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);

            var committed = await reader.Db.GetItemAsync(IsolationLevel.Committed, new GetItemRequest { TableName = Items, Key = Key("a") }, Token);
            Assert.AreEqual(Show(original), Show(committed.Item));

            await client.Db.RollbackTransactionAsync(id, Token);
            Assert.AreEqual(Show(original), Show(await ReadAsync("a")));
        }

        [TestMethod]
        public async Task Bug35AnotherProcessCanWriteEveryTypeOfValue()
        {
            var item = ItemOfEveryType("c");
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            client.Events.OnApplyRequestAsync = (_, _, _) => throw new InvalidOperationException("Crash");
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(
                () => client.Db.PutItemAsync(id, new PutItemRequest { TableName = Items, Item = item }, Token));

            await other.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual(Show(ItemOfEveryType("c")), Show(await ReadAsync("c")));
        }

        [TestMethod]
        public async Task Bug36DeleteHonoursItsCondition()
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await Assert.ThrowsExceptionAsync<ConditionalCheckFailedException>(() => client.Db.DeleteItemAsync(id, new DeleteItemRequest
            {
                TableName = Items,
                Key = Key("a"),
                ConditionExpression = "v = :v",
                ExpressionAttributeValues = new() { [":v"] = new("something else") },
            }, Token));
            await client.Db.RollbackTransactionAsync(id, Token);
            Assert.AreEqual("old", await ReadVAsync("a"));

            id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.DeleteItemAsync(id, new DeleteItemRequest
            {
                TableName = Items,
                Key = Key("a"),
                ConditionExpression = "v = :v",
                ExpressionAttributeValues = new() { [":v"] = new("old") },
            }, Token);
            await client.Db.CommitTransactionAsync(id, Token);
            Assert.AreEqual(0, (await ReadAsync("a")).Count);
        }

        [TestMethod]
        public async Task Bug36DeleteInALargeWriteHonoursItsCondition()
        {
            using var client = CreateClient();
            var delete = new TransactWriteItem
            {
                Delete = new Delete
                {
                    TableName = Items,
                    Key = Key("a"),
                    ConditionExpression = "v = :v",
                    ExpressionAttributeValues = new() { [":v"] = new("something else") },
                }
            };

            await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.TransactWriteItemsAsync(LargeWrite(delete), Token));

            Assert.AreEqual("old", await ReadVAsync("a"));
            Assert.AreEqual(0, (await ReadAsync("many0")).Count);
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Bug37ConditionWithOrDoesNotBypassTheLock(bool put)
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);

            // Just before the write, the transaction is rolled back and another one commits
            client.Events.OnApplyRequestAsync = async (_, _, _) =>
            {
                client.Events.OnApplyRequestAsync = null;
                await other.Db.RollbackTransactionAsync(id, Token);
                var next = await other.Db.BeginTransactionAsync(Token);
                await other.Db.UpdateItemAsync(next, SetV("a", "newer"), Token);
                await other.Db.CommitTransactionAsync(next, Token);
            };

            const string Condition = "v = :old OR attribute_exists(id)";
            var values = new Dictionary<string, AttributeValue> { [":old"] = new("old") };
            var update = SetV("a", "new");
            update.ConditionExpression = Condition;
            update.ExpressionAttributeValues.Add(":old", new("old"));
            await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(() => put
                ? client.Db.PutItemAsync(id, new PutItemRequest
                {
                    TableName = Items,
                    Item = new(Key("a")) { ["v"] = new("new") },
                    ConditionExpression = Condition,
                    ExpressionAttributeValues = values,
                }, Token)
                : client.Db.UpdateItemAsync(id, update, Token));

            Assert.AreEqual("newer", await ReadVAsync("a"));
            Assert.AreEqual(1, (await ReadRawAsync("a")).Count(k => k.Key == "v"));
            Assert.IsFalse((await ReadRawAsync("a")).ContainsKey("_TxId"));
        }

        [TestMethod]
        [DataRow("c", "attribute_not_exists(id)", true)]
        [DataRow("c", "attribute_not_exists(#k)", true)]
        [DataRow("c", "attribute_not_exists(id) OR v = :x", true)]
        [DataRow("c", "attribute_exists(id)", false)]
        [DataRow("c", "attribute_not_exists(v)", true)]
        [DataRow("a", "attribute_not_exists(id)", false)]
        [DataRow("a", "attribute_not_exists(#k)", false)]
        [DataRow("a", "attribute_not_exists(id) OR v = :old", true)]
        [DataRow("a", "attribute_exists(id) AND v = :old", true)]
        [DataRow("a", "attribute_exists(id) AND v = :x", false)]
        public async Task Bug38ConditionsSeeTheItemAsItWasBeforeItWasLocked(string item, string condition, bool succeeds)
        {
            using var client = CreateClient();
            foreach (var kind in new[] { "put", "update", "transact put", "transact update", "large check" })
            {
                await AddItemsAsync();
                var names = condition.Contains("#k", StringComparison.Ordinal) ? new Dictionary<string, string> { ["#k"] = "id" } : [];
                var values = new Dictionary<string, AttributeValue>();
                foreach (var value in s_conditionValues.Where(v => condition.Contains(':' + v, StringComparison.Ordinal)))
                {
                    values.Add(':' + value, new(value));
                }

                var updateValues = new Dictionary<string, AttributeValue>(values) { [":new"] = new("new") };
                var newItem = new Dictionary<string, AttributeValue>(Key(item)) { ["v"] = new("new") };
                const string Set = "SET v = :new";
                var id = kind == "large check" ? null : await client.Db.BeginTransactionAsync(Token);
                Exception? error = null;
                try
                {
                    await (kind switch
                    {
                        "put" => client.Db.PutItemAsync(id!, new PutItemRequest { TableName = Items, Item = newItem, ConditionExpression = condition, ExpressionAttributeNames = names, ExpressionAttributeValues = values }, Token),
                        "update" => client.Db.UpdateItemAsync(id!, new UpdateItemRequest { TableName = Items, Key = Key(item), UpdateExpression = Set, ConditionExpression = condition, ExpressionAttributeNames = names, ExpressionAttributeValues = updateValues }, Token),
                        "transact put" => client.Db.TransactWriteItemsAsync(id!, Write(new TransactWriteItem { Put = new Put { TableName = Items, Item = newItem, ConditionExpression = condition, ExpressionAttributeNames = names, ExpressionAttributeValues = values } }), Token),
                        "transact update" => client.Db.TransactWriteItemsAsync(id!, Write(new TransactWriteItem { Update = new Update { TableName = Items, Key = Key(item), UpdateExpression = Set, ConditionExpression = condition, ExpressionAttributeNames = names, ExpressionAttributeValues = updateValues } }), Token),
                        _ => (Task)client.Db.TransactWriteItemsAsync(LargeWrite(new TransactWriteItem { ConditionCheck = new ConditionCheck { TableName = Items, Key = Key(item), ConditionExpression = condition, ExpressionAttributeNames = names, ExpressionAttributeValues = values } }), Token),
                    });
                }
                catch (Exception ex) when (ex is ConditionalCheckFailedException or TransactionCanceledException)
                {
                    error = ex;
                }

                Assert.AreEqual(succeeds, error == null, $"{kind}: {error?.Message}");
                if (id != null)
                {
                    await (succeeds ? client.Db.CommitTransactionAsync(id, Token) : client.Db.RollbackTransactionAsync(id, Token));
                }

                var expected = succeeds && kind != "large check" ? "new" : item == "a" ? "old" : null;
                Assert.AreEqual(expected, await ReadVAsync(item), kind);
            }
        }

        [TestMethod]
        [DataRow("REMOVE extra", "id=a,n=1,v=old")]
        [DataRow("SET v = :v REMOVE extra", "id=a,n=1,v=new")]
        [DataRow("REMOVE extra SET v = :v", "id=a,n=1,v=new")]
        [DataRow("ADD n :n", "extra=kept,id=a,n=3,v=old")]
        [DataRow("ADD n :n SET v = :v", "extra=kept,id=a,n=3,v=new")]
        [DataRow("set v = :v", "extra=kept,id=a,n=1,v=new")]
        [DataRow("REMOVE OFFSET_SET", "extra=kept,id=a,n=1,v=old")]
        public async Task Bug39EveryKindOfUpdateIsSupported(string expression, string expected)
        {
            using var client = CreateClient();
            foreach (var transact in new[] { false, true })
            {
                await AddItemsAsync();
                var values = new Dictionary<string, AttributeValue>();
                if (expression.Contains(":v", StringComparison.Ordinal))
                {
                    values.Add(":v", new("new"));
                }

                if (expression.Contains(":n", StringComparison.Ordinal))
                {
                    values.Add(":n", new() { N = "2" });
                }

                var id = await client.Db.BeginTransactionAsync(Token);
                await (transact
                    ? client.Db.TransactWriteItemsAsync(id, Write(new TransactWriteItem { Update = new Update { TableName = Items, Key = Key("a"), UpdateExpression = expression, ExpressionAttributeValues = values } }), Token)
                    : (Task)client.Db.UpdateItemAsync(id, new UpdateItemRequest { TableName = Items, Key = Key("a"), UpdateExpression = expression, ExpressionAttributeValues = values }, Token));
                await client.Db.CommitTransactionAsync(id, Token);
                Assert.AreEqual(expected, Show(await ReadRawAsync("a")));
            }
        }

        [TestMethod]
        public async Task Bug40RequestsAreNotChanged()
        {
            using var client = CreateClient();
            var update = SetV("a", "new");
            var put = new PutItemRequest { TableName = Items, Item = new(Key("c")) { ["v"] = new("new") } };
            for (var i = 0; i < 2; i++)
            {
                var id = await client.Db.BeginTransactionAsync(Token);
                await client.Db.UpdateItemAsync(id, update, Token);
                await client.Db.PutItemAsync(id, put, Token);
                await client.Db.CommitTransactionAsync(id, Token);
            }

            Assert.AreEqual("SET v = :v", update.UpdateExpression);
            Assert.AreEqual("id=c,v=new", Show(put.Item));
        }

        [TestMethod]
        public async Task Bug41AnotherProcessCanCommitRequestsWithReturnValues()
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            var update = SetV("a", "new");
            update.ReturnValues = ReturnValue.ALL_OLD;
            var response = await client.Db.UpdateItemAsync(id, update, Token);
            Assert.AreEqual("old", response.Attributes["v"].S);
            await client.Db.PutItemAsync(id, new PutItemRequest { TableName = Items, Item = new(Key("b")) { ["v"] = new("new") }, ReturnValues = ReturnValue.ALL_OLD }, Token);

            await other.Db.CommitTransactionAsync(id, Token);
            Assert.AreEqual("new", await ReadVAsync("a"));
            Assert.AreEqual("new", await ReadVAsync("b"));
        }

        [TestMethod]
        [DataRow("name", false)]
        [DataRow("name", true)]
        [DataRow("a-b", false)]
        [DataRow("a-b", true)]
        public async Task Bug42KeyCanHaveAnyName(string keyName, bool rollback)
        {
            var table = TablePrefix + (keyName == "name" ? "named" : "dashed");
            var key = new Dictionary<string, AttributeValue> { [keyName] = new("a") };
            await PutRawAsync(table, new(key) { ["v"] = new("old") });
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.PutItemAsync(id, new PutItemRequest { TableName = table, Item = new(key) { ["v"] = new("new") } }, Token);
            await (rollback ? client.Db.RollbackTransactionAsync(id, Token) : client.Db.CommitTransactionAsync(id, Token));

            Assert.AreEqual($"{keyName}=a,v={(rollback ? "old" : "new")}", Show(await GetRawAsync(table, key)));
        }

        [TestMethod]
        public async Task CommitIncludesARequestAddedMeanwhile()
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);

            // While the other process makes sure that a has been written, a request to write b is added but not applied
            other.Events.OnAcquireLockAsync = async (_, _, _) =>
            {
                other.Events.OnAcquireLockAsync = null;
                client.Events.OnApplyRequestAsync = (_, _, _) => throw new InvalidOperationException("Crash");
                await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.Db.UpdateItemAsync(id, SetV("b", "new"), Token));
            };
            await other.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual("new", await ReadVAsync("a"));
            Assert.AreEqual("new", await ReadVAsync("b"));
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task RequestObjectCanBeReused(bool rollback)
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            var request = new DeleteItemRequest { TableName = Items, Key = Key("a") };
            await client.Db.DeleteItemAsync(id, request, Token);
            request.Key = Key("b");
            await client.Db.DeleteItemAsync(id, request, Token);
            await (rollback ? client.Db.RollbackTransactionAsync(id, Token) : client.Db.CommitTransactionAsync(id, Token));

            Assert.AreEqual(rollback ? "old" : null, await ReadVAsync("a"));
            Assert.AreEqual(rollback ? "old" : null, await ReadVAsync("b"));
        }

        [TestMethod]
        public async Task Bug44ReadOfAMissingItemAfterCheckingItIsEmpty()
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.TransactWriteItemsAsync(id, Write(new TransactWriteItem
            {
                ConditionCheck = new ConditionCheck { TableName = Items, Key = Key("c"), ConditionExpression = "attribute_not_exists(id)" }
            }), Token);

            var read = await client.Db.GetItemAsync(id, new GetItemRequest { TableName = Items, Key = Key("c") }, Token);
            var transactRead = await client.Db.TransactGetItemsAsync(id, new TransactGetItemsRequest
            {
                TransactItems = [new TransactGetItem { Get = new Get { TableName = Items, Key = Key("c") } }]
            }, Token);
            await client.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual(0, read.Item.Count);
            Assert.AreEqual(0, transactRead.Responses.Single().Item.Count);
            Assert.AreEqual(0, (await ReadAsync("c")).Count);
        }

        [TestMethod]
        [DataRow("update", "UPDATED_NEW")]
        [DataRow("update", "UPDATED_OLD")]
        [DataRow("put", "ALL_NEW")]
        public async Task Bug45UnsupportedReturnValuesAreRefusedBeforeAnythingIsWritten(string kind, string returnValues)
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            var update = SetV("a", "new");
            update.ReturnValues = returnValues;
            var put = new PutItemRequest { TableName = Items, Item = Key("a"), ReturnValues = returnValues };
            await Assert.ThrowsExceptionAsync<NotSupportedException>(
                () => kind == "put" ? client.Db.PutItemAsync(id, put, Token) : client.Db.UpdateItemAsync(id, update, Token));

            Assert.AreEqual("old", await ReadVAsync("a"));
            await client.Db.CommitTransactionAsync(id, Token);
            Assert.AreEqual("old", await ReadVAsync("a"));
        }

        [TestMethod]
        [DataRow("ALL_OLD", "old")]
        [DataRow("ALL_NEW", "new")]
        public async Task Bug41RetryReturnsTheSameValues(string returnValues, string expected)
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);

            // Another process applies the request just before this one locks the item
            client.Events.OnAcquireLockAsync = async (_, _, _) =>
            {
                client.Events.OnAcquireLockAsync = null;
                await Assert.ThrowsExceptionAsync<DuplicateRequestException>(() => other.Db.UpdateItemAsync(id, SetV("a", "newer"), Token));
            };
            var update = SetV("a", "new");
            update.ReturnValues = returnValues;
            var response = await client.Db.UpdateItemAsync(id, update, Token);
            await client.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual(expected, response.Attributes["v"].S);
            Assert.IsFalse(response.Attributes.Keys.Any(k => k.StartsWith("_Tx", StringComparison.Ordinal)));
            Assert.AreEqual("new", await ReadVAsync("a"));
        }

        [TestMethod]
        public async Task ReadsInATransactionCanBeProjected()
        {
            using var client = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);
            var names = new Dictionary<string, string> { ["#v"] = "v" };
            foreach (var item in new[] { "a", "b" })
            {
                var get = new GetItemRequest { TableName = Items, Key = Key(item), ProjectionExpression = "n, #v", ExpressionAttributeNames = names };
                var transactGet = new Get { TableName = Items, Key = Key(item), ProjectionExpression = "n, #v", ExpressionAttributeNames = names };
                var read = await client.Db.GetItemAsync(id, get, Token);
                var transactRead = await client.Db.TransactGetItemsAsync(id, new TransactGetItemsRequest { TransactItems = [new() { Get = transactGet }] }, Token);

                var expected = $"n=1,v={(item == "a" ? "new" : "old")}";
                Assert.AreEqual(expected, Show(read.Item));
                Assert.AreEqual(expected, Show(transactRead.Responses.Single().Item));
            }

            await client.Db.RollbackTransactionAsync(id, Token);
        }

        [TestMethod]
        public async Task Bug46HouseKeepingReachesEveryTransaction()
        {
            using var client = CreateClient();
            for (var i = 0; i < 5; i++)
            {
                var id = await client.Db.BeginTransactionAsync(Token);
                await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);
                await client.Db.CommitTransactionAsync(id, Token);
            }

            var abandoned = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(abandoned, SetV("b", "new"), Token);

            // Finished transactions are kept for a day, so are not dealt with. Other tests leave some unfinished.
            using var housekeeper = CreateClient();
            var log = new List<string>();
            for (var i = 0; i < 50 && !log.Contains($"{abandoned.Id} RolledBack"); i++)
            {
                var request = new RunHouseKeepingRequest(1, DeleteAfterDuration: TimeSpan.FromDays(1), RollbackAfterDuration: TimeSpan.Zero);
                var response = await housekeeper.Db.RunHouseKeepingAsync(request, Token);
                log.AddRange(response.Items.Select(r => $"{r.Transaction.Id} {r.Action}{r.Error?.Message}"));
            }

            Assert.IsFalse(log.Any(l => l.EndsWith("Removed", StringComparison.Ordinal)), "Nothing is old enough to remove");
            Assert.AreEqual("old", await ReadVAsync("b"));
        }

        private static Dictionary<string, AttributeValue> Key(string id)
        {
            return new() { ["id"] = new(id) };
        }

        private UpdateItemRequest SetV(string id, string value)
        {
            return new UpdateItemRequest
            {
                TableName = Items,
                Key = Key(id),
                UpdateExpression = "SET v = :v",
                ExpressionAttributeValues = new() { [":v"] = new(value) },
            };
        }

        private TransactWriteItem Update(string id, string value)
        {
            var update = SetV(id, value);
            return new TransactWriteItem
            {
                Update = new Update
                {
                    TableName = update.TableName,
                    Key = update.Key,
                    UpdateExpression = update.UpdateExpression,
                    ExpressionAttributeValues = update.ExpressionAttributeValues,
                }
            };
        }

        private static TransactWriteItemsRequest Write(params TransactWriteItem[] items)
        {
            return new TransactWriteItemsRequest { TransactItems = [.. items] };
        }

        // Too large for one DynamoDB transaction, so it uses locks
        private TransactWriteItemsRequest LargeWrite(TransactWriteItem last)
        {
            return Write([.. Enumerable
                .Range(0, 100)
                .Select(i => new TransactWriteItem { Put = new Put { TableName = Items, Item = Key($"many{i}") } })
                .Append(last)]);
        }

        private async Task PutRawAsync(string table, Dictionary<string, AttributeValue> item)
        {
            await DynamoDB.PutItemAsync(new PutItemRequest { TableName = table, Item = item }, Token);
        }

        private async Task<Dictionary<string, AttributeValue>> GetRawAsync(string table, Dictionary<string, AttributeValue> key)
        {
            var request = new GetItemRequest { TableName = table, Key = key, ConsistentRead = true };
            return (await DynamoDB.GetItemAsync(request, Token)).Item ?? [];
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Bug133BackupIsNotSavedOnceTheTransactionIsFinished(bool crashes)
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);

            // The client stalls after reading the item and before saving the backup
            client.Events.OnBackupItemImagesAsync = (_, _) => other.Db.RollbackTransactionAsync(id, Token);
            client.Events.OnReleaseLockFromOtherTransactionAsync = (_, _, _) => crashes ? throw new InvalidOperationException("Crash") : Task.CompletedTask;
            if (crashes)
            {
                await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.Db.UpdateItemAsync(id, SetV("a", "new"), Token));
            }
            else
            {
                await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(() => client.Db.UpdateItemAsync(id, SetV("a", "new"), Token));
            }

            var backup = await GetRawAsync(TablePrefix + "images", new() { [ImageAttributeName.ImageId.Value] = new($"{id.Id}_2") });
            Assert.AreEqual(0, backup.Count, "Nothing would ever delete the backup");
            Assert.AreEqual("old", await ReadVAsync("a"));
        }

        /// <summary>
        /// As DynamoDB does, there is a reason for each item in the order they were given, and the item as the caller knows it if asked for.
        /// </summary>
        [TestMethod]
        [DataRow("quick", "a", true)]
        [DataRow("quick", "a", false)]
        [DataRow("quick", "c", true)]
        [DataRow("own", "a", true)]
        [DataRow("own", "a", false)]
        [DataRow("own", "c", true)]
        [DataRow("large", "a", true)]
        [DataRow("large", "a", false)]
        [DataRow("large", "c", true)]
        public async Task Bug134FailedConditionsAreReportedAsDynamoDBDoes(string way, string id, bool returnsItem)
        {
            using var client = CreateClient();
            var before = await ReadAsync(id);
            var returns = returnsItem ? ReturnValuesOnConditionCheckFailure.ALL_OLD : ReturnValuesOnConditionCheckFailure.NONE;
            const string Condition = "extra = :x";
            var x = new Dictionary<string, AttributeValue> { [":x"] = new("something else") };
            foreach (var item in new TransactWriteItem[]
            {
                new() { ConditionCheck = new() { TableName = Items, Key = Key(id), ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns } },
                new() { Delete = new() { TableName = Items, Key = Key(id), ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns } },
                new() { Put = new() { TableName = Items, Item = Key(id), ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns } },
                new() { Update = new() { TableName = Items, Key = Key(id), UpdateExpression = "SET v = :x", ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns } },
            })
            {
                // What is done to the first item is left until later, so it is not in the request that fails
                var request = Write(new TransactWriteItem { Delete = new() { TableName = Items, Key = Key("b") } }, item);
                if (way == "large")
                {
                    request.TransactItems.AddRange(LargeWrite(Update("d", "new")).TransactItems);
                }

                async Task WriteAsync()
                {
                    if (way != "own")
                    {
                        await client.Db.TransactWriteItemsAsync(request, Token);
                        return;
                    }

                    var transaction = await client.Db.BeginTransactionAsync(Token);
                    try
                    {
                        await client.Db.TransactWriteItemsAsync(transaction, request, Token);
                    }
                    finally
                    {
                        await client.Db.RollbackTransactionAsync(transaction, Token);
                    }
                }

                var exception = await Assert.ThrowsExceptionAsync<TransactionCanceledException>(WriteAsync);

                Assert.AreEqual(
                    string.Join(",", request.TransactItems.Select(i => i == item ? "ConditionalCheckFailed" : "None")),
                    string.Join(",", exception.CancellationReasons.Select(r => r.Code)));
                Assert.AreEqual(returnsItem ? Show(before) : string.Empty, Show(exception.CancellationReasons[1].Item ?? []));
                Assert.AreEqual(Show(before), Show(await ReadAsync(id)));
            }
        }

        [TestMethod]
        [DataRow("a", true)]
        [DataRow("a", false)]
        [DataRow("c", true)]
        public async Task Bug135FailedConditionOfOneItemReturnsItAsTheCallerKnowsIt(string id, bool returnsItem)
        {
            using var client = CreateClient();
            var before = await ReadAsync(id);
            var returns = returnsItem ? ReturnValuesOnConditionCheckFailure.ALL_OLD : ReturnValuesOnConditionCheckFailure.NONE;
            const string Condition = "extra = :x";
            var x = new Dictionary<string, AttributeValue> { [":x"] = new("something else") };
            foreach (var write in new Func<TransactionId, Task>[]
            {
                t => client.Db.DeleteItemAsync(t, new() { TableName = Items, Key = Key(id), ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns }, Token),
                t => client.Db.PutItemAsync(t, new() { TableName = Items, Item = Key(id), ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns }, Token),
                t => client.Db.UpdateItemAsync(t, new() { TableName = Items, Key = Key(id), UpdateExpression = "SET v = :x", ConditionExpression = Condition, ExpressionAttributeValues = x, ReturnValuesOnConditionCheckFailure = returns }, Token),
            })
            {
                var transaction = await client.Db.BeginTransactionAsync(Token);
                var exception = await Assert.ThrowsExceptionAsync<ConditionalCheckFailedException>(() => write(transaction));
                Assert.AreEqual(returnsItem ? Show(before) : string.Empty, Show(exception.Item ?? []));
                await client.Db.RollbackTransactionAsync(transaction, Token);
                Assert.AreEqual(Show(before), Show(await ReadAsync(id)));
            }
        }

        /// <summary>The value belongs to another transaction, which may never commit.</summary>
        [TestMethod]
        [DataRow("one", "")]
        [DataRow("one", "v")]
        [DataRow("many", "")]
        [DataRow("many", "v")]
        public async Task Bug138ReadInATransactionThatLostItsLockIsRefused(string way, string projection)
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var id = await client.Db.BeginTransactionAsync(Token);
            TransactionId? next = null;
            client.Events.OnApplyRequestAsync = async (_, _, _) =>
            {
                await other.Db.RollbackTransactionAsync(id, Token);
                next = await other.Db.BeginTransactionAsync(Token);
                await other.Db.UpdateItemAsync(next, SetV("a", "never committed"), Token);
            };

            var projected = projection.Length > 0 ? projection : null;
            Func<Task> read = way == "one"
                ? () => client.Db.GetItemAsync(id, new GetItemRequest { TableName = Items, Key = Key("a"), ProjectionExpression = projected }, Token)
                : () => client.Db.TransactGetItemsAsync(
                    id, new() { TransactItems = [new() { Get = new() { TableName = Items, Key = Key("a"), ProjectionExpression = projected } }] }, Token);
            await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(read);

            await other.Db.RollbackTransactionAsync(next!, Token);
            Assert.AreEqual("old", await ReadVAsync("a"));
        }

        /// <summary>The lock is left by a transaction whose record is gone. The caller gave no condition, so none can have failed.</summary>
        [TestMethod]
        [DataRow("one")]
        [DataRow("many")]
        public async Task Bug139LeftoverLockReleasedByAnotherProcessIsNotAFailure(string way)
        {
            using var client = CreateClient();
            using var other = CreateClient();
            var gone = await other.Db.BeginTransactionAsync(Token);
            await other.Db.GetItemAsync(gone, new GetItemRequest { TableName = Items, Key = Key("a") }, Token);
            await DynamoDB.DeleteItemAsync(
                new DeleteItemRequest { TableName = TablePrefix + "transactions", Key = new() { [TransactionAttributeName.TXID.Value] = new(gone.Id) } }, Token);

            client.Events.OnReleaseLockFromOtherTransactionAsync = async (_, _, _) =>
                await PutRawAsync(Items, new(Key("a")) { ["v"] = new("released") });
            if (way == "one")
            {
                var id = await client.Db.BeginTransactionAsync(Token);
                await client.Db.UpdateItemAsync(id, SetV("a", "new"), Token);
                await client.Db.CommitTransactionAsync(id, Token);
            }
            else
            {
                await client.Db.TransactWriteItemsAsync(
                    new() { TransactItems = [new() { Put = new() { TableName = Items, Item = new(Key("a")) { ["v"] = new("new") } } }] }, Token);
            }

            Assert.AreEqual("new", await ReadVAsync("a"));
        }

        private async Task<Dictionary<string, AttributeValue>> ReadRawAsync(string id)
        {
            return await GetRawAsync(Items, Key(id));
        }

        private async Task<Dictionary<string, AttributeValue>> ReadAsync(string id)
        {
            var item = await ReadRawAsync(id);
            Assert.IsFalse(item.Keys.Any(k => k.StartsWith("_Tx", StringComparison.Ordinal)), "Still locked");
            return item;
        }

        private async Task<string?> ReadVAsync(string id)
        {
            return (await ReadAsync(id)).TryGetValue("v", out var value) ? value.S : null;
        }

        private static Dictionary<string, AttributeValue> ItemOfEveryType(string id)
        {
            return new(Key(id))
            {
                ["v"] = new("old"),
                ["empty"] = new(string.Empty),
                ["number"] = new() { N = "12.5" },
                ["yes"] = new() { BOOL = true },
                ["no"] = new() { BOOL = false },
                ["nothing"] = new() { NULL = true },
                ["bytes"] = new() { B = new MemoryStream([0, 255, 128, 65]) },
                ["strings"] = new() { SS = ["x", "y"] },
                ["numbers"] = new() { NS = ["1", "2"] },
                ["byteSets"] = new() { BS = [new MemoryStream([255]), new MemoryStream([1, 2])] },
                ["noElements"] = new() { L = [], IsLSet = true },
                ["noAttributes"] = new() { M = [], IsMSet = true },
                ["list"] = new() { L = [new("x"), new() { BOOL = false }, new() { L = [new() { NULL = true }] }] },
                ["map"] = new() { M = new() { ["inner"] = new() { L = [new() { N = "3" }, new() { M = new() { ["deep"] = new() { BOOL = true } } }] } } },
            };
        }

        private static string Show(Dictionary<string, AttributeValue> item)
        {
            return string.Join(",", item.OrderBy(a => a.Key, StringComparer.Ordinal).Select(a => $"{a.Key}={Show(a.Value)}"));
        }

        private static string Show(AttributeValue v)
        {
            return v.S ?? v.N
                ?? (v.IsBOOLSet ? v.BOOL.ToString() : null)
                ?? (v.NULL ? "null" : null)
                ?? (v.B != null ? Convert.ToHexString(v.B.ToArray()) : null)
                ?? (v.SS?.Count > 0 ? $"SS({string.Join(",", v.SS.Order(StringComparer.Ordinal))})" : null)
                ?? (v.NS?.Count > 0 ? $"NS({string.Join(",", v.NS.Order(StringComparer.Ordinal))})" : null)
                ?? (v.BS?.Count > 0 ? $"BS({string.Join(",", v.BS.Select(b => Convert.ToHexString(b.ToArray())).Order(StringComparer.Ordinal))})" : null)
                ?? (v.IsLSet ? $"[{string.Join(",", v.L.Select(Show))}]" : null)
                ?? (v.IsMSet ? $"{{{Show(v.M)}}}" : throw new NotSupportedException());
        }
    }
}
