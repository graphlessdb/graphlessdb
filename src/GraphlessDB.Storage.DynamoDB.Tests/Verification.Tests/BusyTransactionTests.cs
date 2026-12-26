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
    /// Checks on the library what Transactions.tla says about callers. Clients write to the same items at once, while DynamoDB
    /// cancels requests because items are busy, clients crash, and housekeeping removes transactions as soon as they finish.
    /// Whoever is told that a write succeeded must find all of it, and whoever is told that it failed must find none.
    /// </summary>
    [TestClass]
    public sealed class BusyTransactionTests
    {
        private static readonly string[] s_items = ["a", "b", "c", "d"];

        public TestContext TestContext { get; set; } = null!;

        private CancellationToken Token => TestContext.CancellationTokenSource.Token;

        [TestMethod]
        public async Task CallersAreToldTheTruth()
        {
            var outcomes = new Dictionary<bool, int> { [true] = 0, [false] = 0 };
            await Parallel.ForEachAsync(Enumerable.Range(0, 1500), new ParallelOptions { MaxDegreeOfParallelism = 8 }, async (seed, _) =>
            {
                foreach (var write in await RunAsync(seed))
                {
                    lock (outcomes)
                    {
                        if (write.Succeeded is { } succeeded)
                        {
                            outcomes[succeeded]++;
                        }
                    }
                }
            });

            // Otherwise this would show nothing
            Assert.IsTrue(outcomes[true] > 1000, $"Only {outcomes[true]} succeeded");
            Assert.IsTrue(outcomes[false] > 1000, $"Only {outcomes[false]} failed");
        }

        private async Task<List<WriteAttempt>> RunAsync(int seed)
        {
            var tables = new InMemoryTables(ImmutableDictionary<string, string>
                .Empty
                .Add("items", "id")
                .Add("transactions", TransactionAttributeName.TXID.Value)
                .Add("images", ImageAttributeName.ImageId.Value));

            // Each write adds a different power of 2, so an item's value shows which writes it has
            var random = new Random(seed);
            var writes = Enumerable
                .Range(0, 9)
                .Select(i => new WriteAttempt(1 << i, [.. s_items.OrderBy(_ => random.Next()).Take(random.Next(2, 5))], random.Next()))
                .ToList();

            var finished = false;
            var housekeeping = Task.Run(async () =>
            {
                using var housekeeper = new TransactionClient(tables, TimeSpan.Zero, batchSize: 2);
                while (!finished)
                {
                    await housekeeper.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(100, TimeSpan.Zero, TimeSpan.FromMilliseconds(2)), Token);
                    await Task.Delay(1, Token);
                }
            });
            await Task.WhenAll(writes.Chunk(3).Select(own => Task.Run(async () =>
            {
                foreach (var write in own)
                {
                    await RunAsync(tables, write);
                }
            })));
            finished = true;
            await housekeeping;

            using var last = new TransactionClient(tables, TimeSpan.Zero);
            var response = await last.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(1000, TimeSpan.Zero, TimeSpan.Zero), Token);
            Assert.IsTrue(response.Items.All(i => i.Error == null), $"seed {seed}: {response.Items.FirstOrDefault(i => i.Error != null)?.Error}");

            var rows = tables.ReadAll("items");
            Assert.IsFalse(rows.Any(r => r.ContainsKey(ItemAttributeName.TXID.Value)), $"seed {seed}: an item is still locked");
            var values = rows.ToDictionary(r => r["id"].S, r => int.Parse(r["n"].N, CultureInfo.InvariantCulture));
            foreach (var write in writes)
            {
                var written = write.Items.Count(i => (values.GetValueOrDefault(i) & write.Amount) != 0);
                Assert.IsTrue(written == 0 || written == write.Items.Count, $"seed {seed}: only part of a write was made");
                Assert.IsTrue(write.Succeeded == null || write.Succeeded == (written > 0), $"seed {seed}: told {write.Succeeded}, but {written} items were written: {write.Error}");
            }

            return writes;
        }

        private async Task RunAsync(InMemoryTables tables, WriteAttempt write)
        {
            var random = new Random(write.Seed);
            var crashed = false;
            using var client = new TransactionClient(tables, TimeSpan.Zero, batchSize: 2);
            client.BeforeRequest = async request =>
            {
                await Task.Yield();
                lock (random)
                {
                    crashed |= random.Next(150) == 0;
                    if (crashed)
                    {
                        throw new CrashException();
                    }

                    if (request is TransactWriteItemsRequest or TransactGetItemsRequest && random.Next(6) == 0)
                    {
                        throw new TransactionCanceledException("Transaction cancelled")
                        {
                            CancellationReasons = [new CancellationReason { Code = "TransactionConflict" }]
                        };
                    }
                }
            };

            try
            {
                await client.Db.TransactWriteItemsAsync(
                    new TransactWriteItemsRequest
                    {
                        TransactItems = [.. write.Items
                            .Select(id => new TransactWriteItem
                            {
                                Update = new Update
                                {
                                    TableName = "items",
                                    Key = new() { ["id"] = new(id) },
                                    UpdateExpression = "ADD n :n",
                                    ExpressionAttributeValues = new() { [":n"] = new() { N = write.Amount.ToString(CultureInfo.InvariantCulture) } },
                                }
                            })]
                    },
                    Token);
                write.Succeeded = true;
            }
            catch (CrashException)
            {
                // No one is told anything
            }
            catch (Exception ex)
            {
                write.Succeeded = crashed ? null : false;
                write.Error = ex;
            }
        }

        private sealed class WriteAttempt(int amount, ImmutableList<string> items, int seed)
        {
            public int Amount { get; } = amount;

            public ImmutableList<string> Items { get; } = items;

            public int Seed { get; } = seed;

            public bool? Succeeded { get; set; }

            public Exception? Error { get; set; }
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
    }
}
