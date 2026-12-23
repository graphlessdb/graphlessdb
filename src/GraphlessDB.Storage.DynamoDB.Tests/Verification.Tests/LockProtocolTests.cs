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
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Runs the real transaction code over an in-memory DynamoDB, including the schedules in
    /// src/Verification/Counterexamples.dfy which used to corrupt data. Bug numbers refer to src/Verification/BUGS.md.
    /// </summary>
    [TestClass]
    public sealed class LockProtocolTests
    {
        private const string Original = "1";
        private const string Written = "11";
        private const string WrittenByOther = "99";

        private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>
            .Empty
            .Add("items", "id")
            .Add("transactions", TransactionAttributeName.TXID.Value)
            .Add("images", ImageAttributeName.ImageId.Value));

        public TestContext TestContext { get; set; } = null!;

        private CancellationToken Token => TestContext.CancellationTokenSource.Token;

        [TestInitialize]
        public void AddItem()
        {
            _tables.Write([new RowWrite("items", Key(), _ => true, _ => new(Key()) { ["amount"] = new AttributeValue { N = Original } })]);
        }

        [TestMethod]
        public async Task CommitAndRollbackWorkWithoutInterference()
        {
            using var client = new Client(_tables);

            var rolledBack = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(rolledBack, SetAmount(Written), Token);
            Assert.AreEqual(Written, Amount());
            await client.Db.RollbackTransactionAsync(rolledBack, Token);
            Assert.AreEqual(Original, Amount());
            Assert.IsFalse(IsLocked());

            var committed = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(committed, SetAmount(Written), Token);
            await client.Db.CommitTransactionAsync(committed, Token);
            Assert.AreEqual(Written, Amount());
            Assert.IsFalse(IsLocked());
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task Bug1WriteIsNotAppliedAfterRollback()
        {
            using var client = new Client(_tables);
            using var other = new Client(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);

            client.Events.OnAcquireLockAsync = async (_, _, token) =>
            {
                client.Events.OnAcquireLockAsync = null;
                await other.Db.RollbackTransactionAsync(id, token);
            };

            await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(
                () => client.Db.UpdateItemAsync(id, SetAmount(Written), Token));

            Assert.AreEqual(TransactionState.RolledBack, await other.StateAsync(id, Token));
            Assert.AreEqual(Original, Amount());
            Assert.IsFalse(IsLocked());
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task Bug2WriteAppliedDuringRollbackIsUndone()
        {
            using var client = new Client(_tables);
            using var other = new Client(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);

            var itemRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            other.BeforeRequest = async request =>
            {
                if (request is TransactWriteItemsRequest)
                {
                    itemRead.TrySetResult();
                    await applied.Task;
                }
            };

            Task? rollback = null;
            client.Events.OnApplyRequestAsync = async (_, _, token) =>
            {
                rollback = other.Db.RollbackTransactionAsync(id, token);
                await itemRead.Task;
            };

            await client.Db.UpdateItemAsync(id, SetAmount(Written), Token);
            applied.SetResult();
            await rollback!;

            Assert.AreEqual(TransactionState.RolledBack, await other.StateAsync(id, Token));
            Assert.AreEqual(Original, Amount());
            Assert.IsFalse(IsLocked());
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task Bug3SlowRollbackKeepsAnotherCommittedTransaction()
        {
            using var client = new Client(_tables);
            using var slow = new Client(_tables);
            using var fast = new Client(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetAmount(Written), Token);

            slow.BeforeRequest = async request =>
            {
                if (request is TransactWriteItemsRequest)
                {
                    slow.BeforeRequest = _ => Task.CompletedTask;
                    await fast.Db.RollbackTransactionAsync(id, Token);

                    var next = await fast.Db.BeginTransactionAsync(Token);
                    await fast.Db.UpdateItemAsync(next, SetAmount(WrittenByOther), Token);
                    await fast.Db.CommitTransactionAsync(next, Token);
                    Assert.AreEqual(WrittenByOther, Amount());
                }
            };

            await slow.Db.RollbackTransactionAsync(id, Token);

            Assert.AreEqual(WrittenByOther, Amount());
            Assert.IsFalse(IsLocked());
        }

        [TestMethod]
        public async Task Bug4RollbackSucceedsWhileAnotherTransactionHoldsTheItem()
        {
            using var holder = new Client(_tables);
            using var client = new Client(_tables);
            var held = await holder.Db.BeginTransactionAsync(Token);
            await holder.Db.UpdateItemAsync(held, SetAmount(Written), Token);

            var id = await client.Db.BeginTransactionAsync(Token);
            await Assert.ThrowsExceptionAsync<TransactionConflictedException>(
                () => client.Db.UpdateItemAsync(id, SetAmount(WrittenByOther), Token));
            await client.Db.RollbackTransactionAsync(id, Token);
            Assert.AreEqual(TransactionState.RolledBack, await client.StateAsync(id, Token));

            await holder.Db.CommitTransactionAsync(held, Token);
            Assert.AreEqual(Written, Amount());
            Assert.IsFalse(IsLocked());
        }

        [TestMethod]
        public async Task LargestAllowedRequestCanBeLockedAndCommitted()
        {
            using var client = new Client(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.TransactWriteItemsAsync(id, new TransactWriteItemsRequest
            {
                TransactItems = Enumerable
                    .Range(0, 100)
                    .Select(i => new TransactWriteItem
                    {
                        Put = new Put
                        {
                            TableName = "items",
                            Item = new() { ["id"] = new AttributeValue($"new{i}") },
                            ExpressionAttributeNames = [],
                            ExpressionAttributeValues = [],
                        }
                    })
                    .ToList()
            }, Token);
            await client.Db.CommitTransactionAsync(id, Token);

            var items = _tables.ReadAll("items");
            Assert.AreEqual(101, items.Count);
            Assert.IsFalse(items.Any(i => i.ContainsKey(ItemAttributeName.TXID.Value)));
        }

        [TestMethod]
        public async Task Bug5HousekeepingCleansUpAbandonedAndFinishedTransactions()
        {
            using var client = new Client(_tables);
            var finished = await client.Db.BeginTransactionAsync(Token);
            await client.Db.CommitTransactionAsync(finished, Token);
            var abandoned = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(abandoned, SetAmount(Written), Token);

            using var housekeeper = new Client(_tables);
            var response = await housekeeper.Db.RunHouseKeepingAsync(
                new RunHouseKeepingRequest(10, TimeSpan.Zero, TimeSpan.Zero), Token);

            var actions = response.Items.ToDictionary(i => i.Transaction.Id, i => i.Action);
            Assert.AreEqual(2, actions.Count);
            Assert.AreEqual(HouseKeepTransactionAction.Removed, actions[finished.Id]);
            Assert.AreEqual(HouseKeepTransactionAction.RolledBack, actions[abandoned.Id]);
            Assert.AreEqual(Original, Amount());
            Assert.IsFalse(IsLocked());
            Assert.AreEqual(1, _tables.ReadAll("transactions").Count);

            await housekeeper.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(10, TimeSpan.Zero, TimeSpan.Zero), Token);
            Assert.AreEqual(0, _tables.ReadAll("transactions").Count);
        }

        [TestMethod]
        public async Task Bug6AnotherProcessCanCommitAfterCrashBetweenBackupAndApply()
        {
            using var client = new Client(_tables);
            var id = await CrashBeforeApplyAsync(client);

            using var other = new Client(_tables);
            await other.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual(TransactionState.Committed, await other.StateAsync(id, Token));
            Assert.AreEqual(Written, Amount());
            Assert.IsFalse(IsLocked());
            Assert.AreEqual(0, _tables.ReadAll("images").Count);
        }

        [TestMethod]
        public async Task Bug6KeptBackupIsRestoredByRollback()
        {
            using var client = new Client(_tables);
            var id = await CrashBeforeApplyAsync(client);

            using var other = new Client(_tables);

            // Any further request first applies the outstanding write, using the backup which is already there
            await other.Db.GetItemAsync(
                id,
                new GetItemRequest { TableName = "items", Key = new() { ["id"] = new AttributeValue("another") } },
                Token);
            Assert.AreEqual(Written, Amount());

            await other.Db.RollbackTransactionAsync(id, Token);
            Assert.AreEqual(Original, Amount());
            Assert.IsFalse(IsLocked());
        }

        [TestMethod]
        public async Task Bug8HousekeepingReportsThatItFinishedACommit()
        {
            using var client = new Client(_tables);
            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetAmount(Written), Token);
            client.Events.OnDoCommitBeginAsync = (_, _) => Task.FromResult(true);
            await client.Db.CommitTransactionAsync(id, Token);
            Assert.AreEqual(TransactionState.Committing, await client.StateAsync(id, Token));

            using var housekeeper = new Client(_tables);
            var response = await housekeeper.Db.RunHouseKeepingAsync(
                new RunHouseKeepingRequest(10, TimeSpan.Zero, TimeSpan.Zero), Token);

            Assert.AreEqual(TransactionState.Committed, await housekeeper.StateAsync(id, Token));
            Assert.AreEqual(Written, Amount());
            Assert.IsFalse(IsLocked());
            Assert.IsNull(response.Items[0].Error);
            Assert.AreEqual(HouseKeepTransactionAction.Committed, response.Items[0].Action);
        }

        [TestMethod]
        public async Task Bug8LockIsTakenWhenItsStaleOwnerCommitsDuringConflictResolution()
        {
            using var owner = new Client(_tables);
            var owning = await owner.Db.BeginTransactionAsync(Token);
            await owner.Db.UpdateItemAsync(owning, SetAmount(Written), Token);

            // The owner looks abandoned, so the client tries to roll it back, but it commits just before that
            using var client = new Client(_tables, TimeSpan.Zero);
            client.BeforeRequest = async request =>
            {
                if (request is UpdateItemRequest { TableName: "transactions" } update
                    && update.Key[TransactionAttributeName.TXID.Value].S == owning.Id)
                {
                    client.BeforeRequest = _ => Task.CompletedTask;
                    await owner.Db.CommitTransactionAsync(owning, Token);
                    Assert.AreEqual(Written, Amount());
                }
            };

            var id = await client.Db.BeginTransactionAsync(Token);
            await client.Db.UpdateItemAsync(id, SetAmount(WrittenByOther), Token);
            await client.Db.CommitTransactionAsync(id, Token);

            Assert.AreEqual(TransactionState.Committed, await client.StateAsync(owning, Token));
            Assert.AreEqual(WrittenByOther, Amount());
            Assert.IsFalse(IsLocked());
        }

        private async Task<TransactionId> CrashBeforeApplyAsync(Client client)
        {
            var id = await client.Db.BeginTransactionAsync(Token);
            client.Events.OnApplyRequestAsync = (_, _, _) => throw new InvalidOperationException("Crash");
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(
                () => client.Db.UpdateItemAsync(id, SetAmount(Written), Token));
            Assert.AreEqual(1, _tables.ReadAll("images").Count);
            return id;
        }

        private static Dictionary<string, AttributeValue> Key()
        {
            return new() { ["id"] = new AttributeValue("item") };
        }

        private static UpdateItemRequest SetAmount(string amount)
        {
            return new UpdateItemRequest
            {
                TableName = "items",
                Key = Key(),
                UpdateExpression = "SET #amount = :amount",
                ExpressionAttributeNames = new() { ["#amount"] = "amount" },
                ExpressionAttributeValues = new() { [":amount"] = new AttributeValue { N = amount } },
            };
        }

        private string Amount()
        {
            return _tables.Read("items", Key())["amount"].N;
        }

        private bool IsLocked()
        {
            return _tables.Read("items", Key()).ContainsKey(ItemAttributeName.TXID.Value);
        }

        // One process: its own service scope and caches, over shared tables.
        private sealed class Client : IDisposable
        {
            private readonly ServiceProvider _provider;
            private readonly IServiceScope _scope;

            public Client(InMemoryTables tables, TimeSpan? staleDuration = null)
            {
                _provider = new ServiceCollection()
                    .AddDynamoDBTransactionsWithDefaultStorage()
                    .Configure<AmazonDynamoDBOptions>(o => o.TransactionStaleDuration = staleDuration ?? o.TransactionStaleDuration)
                    .Configure<TransactionStoreOptions>(o => o.TransactionTableName = "transactions")
                    .Configure<ItemImageStoreOptions>(o => o.ItemImageTableName = "images")
                    .AddSingleton<IAmazonDynamoDB>(InMemoryDynamoDB.Create(tables, r => BeforeRequest(r)))
                    .BuildServiceProvider();
                _scope = _provider.CreateScope();
            }

            public Func<object, Task> BeforeRequest { get; set; } = _ => Task.CompletedTask;

            public IAmazonDynamoDBWithTransactions Db => _scope.ServiceProvider.GetRequiredService<IAmazonDynamoDBWithTransactions>();

            public ITransactionServiceEvents Events => _scope.ServiceProvider.GetRequiredService<ITransactionServiceEvents>();

            public async Task<TransactionState> StateAsync(TransactionId id, CancellationToken cancellationToken)
            {
                var store = _scope.ServiceProvider.GetRequiredService<ITransactionStore>();
                return (await store.GetAsync(id, true, cancellationToken)).State;
            }

            public void Dispose()
            {
                _scope.Dispose();
                _provider.Dispose();
            }
        }
    }
}
