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
using System.Globalization;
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
    /// Runs the real library through random interleavings of what Transactions.dfy proves for every one. Clients add to
    /// several items at once, one database call at a time in a random order, and crash at random. Any client can continue
    /// or finish a transaction that another began. Afterwards each item must hold exactly what the committed
    /// transactions added to it.
    /// </summary>
    [TestClass]
    public sealed class RandomTransactionTests
    {
        private static readonly string[] s_items = ["a", "b", "c", "d"];

        public TestContext TestContext { get; set; } = null!;

        private CancellationToken Token => TestContext.CancellationTokenSource.Token;

        [TestMethod]
        public async Task ItemsHoldExactlyWhatWasCommitted()
        {
            var committed = 0;
            var rolledBack = 0;
            for (var seed = 0; seed < 700; seed++)
            {
                var outcomes = await RunAsync(new Random(seed), $"seed {seed}");
                committed += outcomes.Count(o => o == TransactionState.Committed);
                rolledBack += outcomes.Count(o => o == TransactionState.RolledBack);
            }

            // Otherwise this would show nothing
            Assert.IsTrue(committed > 300, $"Only {committed} committed");
            Assert.IsTrue(rolledBack > 300, $"Only {rolledBack} rolled back");
        }

        private async Task<List<TransactionState>> RunAsync(Random random, string context)
        {
            var tables = new InMemoryTables(ImmutableDictionary<string, string>
                .Empty
                .Add("items", "id")
                .Add("transactions", TransactionAttributeName.TXID.Value)
                .Add("images", ImageAttributeName.ImageId.Value));
            var scheduler = new Scheduler(random);

            var attempts = new List<Attempt>();
            var quick = new Dictionary<string, int>();
            var clients = Enumerable.Range(0, 3).Select(_ => new TransactionClient(tables, TimeSpan.Zero)).ToList();
            foreach (var client in clients)
            {
                client.BeforeRequest = _ => scheduler.WaitAsync(canCrash: true);
            }

            var tasks = clients.Select(_ => RunClientAsync(clients, random, attempts, quick)).ToList();
            scheduler.RunUntilIdle();
            Assert.IsTrue(tasks.All(t => t.IsCompleted), $"{context}: a client is stuck");
            await Task.WhenAll(tasks);

            // Housekeeping finishes whatever was abandoned
            using var housekeeper = new TransactionClient(tables, TimeSpan.Zero);
            var response = await housekeeper.Db.RunHouseKeepingAsync(
                new RunHouseKeepingRequest(1000, DeleteAfterDuration: TimeSpan.FromDays(1), RollbackAfterDuration: TimeSpan.Zero), Token);
            foreach (var item in response.Items)
            {
                Assert.IsNull(item.Error, $"{context}: {item.Error}");
            }

            var outcomes = new List<TransactionState>();
            var expected = new Dictionary<string, int>(quick);
            foreach (var attempt in attempts)
            {
                var transaction = await housekeeper.GetAsync(attempt.Id, Token);
                outcomes.Add(transaction.State);
                Assert.IsTrue(attempt.Outcome == null || attempt.Outcome == transaction.State, $"{context}: reported {attempt.Outcome}, but is {transaction.State}");

                // A request may have been added even though the client that made it crashed
                var stored = transaction
                    .Requests
                    .Select(r => r.GetRequest())
                    .OfType<TransactWriteItemsRequest>()
                    .SelectMany(r => r.TransactItems)
                    .ToDictionary(i => i.Update.Key["id"].S, i => int.Parse(i.Update.ExpressionAttributeValues[":n"].N, CultureInfo.InvariantCulture));
                Assert.IsTrue(attempt.Acknowledged.All(stored.Contains), $"{context}: a request was lost");
                foreach (var (item, amount) in stored.Where(_ => transaction.State == TransactionState.Committed))
                {
                    expected[item] = expected.GetValueOrDefault(item) + amount;
                }
            }

            var actual = tables.ReadAll("items");
            Assert.IsFalse(actual.Any(row => row.Keys.Any(k => k.StartsWith("_Tx", StringComparison.Ordinal))), $"{context}: an item is still locked");
            Assert.AreEqual(
                string.Join(",", expected.OrderBy(e => e.Key, StringComparer.Ordinal).Select(e => $"{e.Key}={e.Value}")),
                string.Join(",", actual.OrderBy(r => r["id"].S, StringComparer.Ordinal).Select(r => $"{r["id"].S}={r["n"].N}")),
                context);
            clients.ForEach(c => c.Dispose());
            return outcomes;
        }

        // Makes three transactions, each adding to some items in one or more requests, any of which any client can make
        private async Task RunClientAsync(
            List<TransactionClient> clients, Random random, List<Attempt> attempts, Dictionary<string, int> quick)
        {
            IAmazonDynamoDBWithTransactions AnyClient()
            {
                return clients[random.Next(clients.Count)].Db;
            }

            for (var i = 0; i < 3; i++)
            {
                var amounts = s_items
                    .OrderBy(_ => random.Next())
                    .Take(random.Next(1, 4))
                    .ToDictionary(item => item, _ => random.Next(1, 100));
                if (random.Next(5) == 0)
                {
                    if (await TryAsync(() => AnyClient().TransactWriteItemsAsync(Write(amounts), Token)))
                    {
                        amounts.ToList().ForEach(a => quick[a.Key] = quick.GetValueOrDefault(a.Key) + a.Value);
                    }

                    continue;
                }

                Attempt? attempt = null;
                if (!await TryAsync(async () => attempt = new Attempt(await AnyClient().BeginTransactionAsync(Token))))
                {
                    continue;
                }

                attempts.Add(attempt!);
                foreach (var batch in amounts.Chunk(random.Next(1, 3)))
                {
                    if (random.Next(3) == 0)
                    {
                        await TryAsync(() => AnyClient().GetItemAsync(attempt!.Id, new GetItemRequest { TableName = "items", Key = Key(batch[0].Key) }, Token));
                    }

                    if (await TryAsync(() => AnyClient().TransactWriteItemsAsync(attempt!.Id, Write(batch), Token)))
                    {
                        attempt!.Acknowledged.AddRange(batch);
                    }
                }

                // Sometimes two clients finish it at once, and may disagree
                await Task.WhenAll(Enumerable.Range(0, random.Next(1, 3)).Select(_ => FinishAsync(AnyClient(), random, attempt!)));
            }
        }

        private async Task FinishAsync(IAmazonDynamoDBWithTransactions client, Random random, Attempt attempt)
        {
            var outcome = random.Next(5) == 0 ? TransactionState.RolledBack : TransactionState.Committed;
            if (await TryAsync(() => outcome == TransactionState.Committed
                ? client.CommitTransactionAsync(attempt.Id, Token)
                : client.RollbackTransactionAsync(attempt.Id, Token)))
            {
                Assert.IsTrue(attempt.Outcome == null || attempt.Outcome == outcome, "Both committed and rolled back");
                attempt.Outcome = outcome;
            }
        }

        // Whether it succeeded, rather than crashing or being stopped by another transaction
        private static async Task<bool> TryAsync(Func<Task> action)
        {
            try
            {
                await action();
                return true;
            }
            catch (Exception ex) when (ex is CrashException
                or TransactionException
                or TransactionCompletedException
                or TransactionConflictedException
                or TransactionCanceledException)
            {
                return false;
            }
        }

        private sealed class Attempt(TransactionId id)
        {
            public TransactionId Id { get; } = id;

            public List<KeyValuePair<string, int>> Acknowledged { get; } = [];

            public TransactionState? Outcome { get; set; }
        }

        private static TransactWriteItemsRequest Write(IEnumerable<KeyValuePair<string, int>> amounts)
        {
            return new TransactWriteItemsRequest
            {
                TransactItems = [.. amounts
                    .Select(a => new TransactWriteItem
                    {
                        Update = new Update
                        {
                            TableName = "items",
                            Key = Key(a.Key),
                            UpdateExpression = "ADD n :n",
                            ExpressionAttributeValues = new() { [":n"] = new() { N = a.Value.ToString(CultureInfo.InvariantCulture) } },
                        }
                    })]
            };
        }

        private static Dictionary<string, AttributeValue> Key(string id)
        {
            return new() { ["id"] = new(id) };
        }

        private sealed class CrashException : Exception
        {
            public CrashException(string message) : base(message)
            {
            }

            public CrashException(string message, Exception innerException) : base(message, innerException)
            {
            }

            public CrashException() : base()
            {
            }
        }

        /// <summary>
        /// Holds every database call until it is chosen. Everything runs on one thread, so a seed always gives the same run.
        /// </summary>
        private sealed class Scheduler(Random random)
        {
            private readonly List<TaskCompletionSource> _waiting = [];

            public Task WaitAsync(bool canCrash)
            {
                if (canCrash && random.Next(25) == 0)
                {
                    throw new CrashException();
                }

                var call = new TaskCompletionSource();
                _waiting.Add(call);
                return call.Task;
            }

            public void RunUntilIdle()
            {
                while (_waiting.Count > 0)
                {
                    var next = random.Next(_waiting.Count);
                    var call = _waiting[next];
                    _waiting.RemoveAt(next);
                    call.SetResult();
                }
            }
        }
    }
}
