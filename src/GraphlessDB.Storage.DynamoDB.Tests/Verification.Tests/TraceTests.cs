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
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Records what the library does while clients write to the same items at once, for TLC to check that Transactions.tla
    /// allows it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class TraceTests
    {
        private const string DirectoryVariable = "GRAPHLESSDB_TRACE_DIRECTORY";
        private const string SeedVariable = "GRAPHLESSDB_TRACE_SEED";
        private const int RunCount = 80;

        // Most runs have fewer than 100. One that gets this far is going round in circles.
        private const int MaxLines = 1000;

        public TestContext TestContext { get; set; } = null!;

        // The items of each client in turn. A quick client's are written in one request, and others in batches of 2.
        [TestMethod]
        [DataRow("Batches", "abc;abc", "")]
        [DataRow("QuickWrite", "abc;bc", "c2")]
        [DataRow("ThreeClients", "a;a;a", "")]
        public async Task RunsAreRecorded(string name, string items, string quick)
        {
            var firstSeed = Environment.GetEnvironmentVariable(SeedVariable) is { Length: > 0 } text ? int.Parse(text, CultureInfo.InvariantCulture) : 0;
            var clients = items.Split(';').Select((own, i) => new Client($"c{i + 1}", own, quick == $"c{i + 1}")).ToImmutableList();
            var databases = new Dictionary<string, int>();
            var runs = new List<List<Line>>();
            for (var seed = firstSeed; seed < firstSeed + RunCount; seed++)
            {
                runs.Add(await new Recording(clients, databases, seed, TestContext.CancellationTokenSource.Token).RunAsync());
            }

            // Before anything is asserted, as TLC may be able to say what went wrong
            if (Environment.GetEnvironmentVariable(DirectoryVariable) is { Length: > 0 } directory)
            {
                await WriteAsync(directory, $"Trace{name}", clients, databases, runs);
            }

            Assert.IsFalse(runs.Any(run => run.Count >= MaxLines), "A run did not finish");
            var lines = runs.SelectMany(run => run).ToList();
            foreach (var response in new[] { "ok", "failed", "busy", "lost", "threw" })
            {
                Assert.IsTrue(lines.Any(l => l.Response == response), $"No request or call was {response}");
            }

            foreach (var kind in Enum.GetValues<Kind>())
            {
                Assert.IsTrue(lines.Any(l => l.Kind == kind), $"There was no {kind}");
            }
        }

        private static async Task WriteAsync(
            string directory, string name, ImmutableList<Client> clients, Dictionary<string, int> databases, List<List<Line>> runs)
        {
            // Without TLCEval, TLC works out all of the runs again whenever it looks at one line
            var ids = string.Join(", ", clients.Select(c => c.Id));
            var module = new StringBuilder()
                .AppendLine(CultureInfo.InvariantCulture, $"---- MODULE {name} ----")
                .AppendLine("EXTENDS TraceTransactions")
                .AppendLine(CultureInfo.InvariantCulture, $"CONSTANTS {ids}, h1")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedBatches == {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Batches.Select(ToSet))}>>"))}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedDatabases == TLCEval(<<\n{string.Join(",\n", databases.OrderBy(d => d.Value).Select(d => d.Key))}>>)")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedRuns == TLCEval(<<\n{string.Join(",\n", runs.Select(run => $"<<{string.Join(",\n", run)}>>"))}>>)")
                .AppendLine("====");
            var config = $"""
                \* Module: {name}
                SPECIFICATION TraceSpec
                CONSTANTS
                  {string.Join("  ", clients.Select(c => $"{c.Id} = {c.Id}"))}  h1 = h1  None = None  defaultInitValue = None
                  Clients = {ids.Insert(0, "{") + "}"}
                  Quick = {"{" + string.Join(", ", clients.Where(c => c.IsQuick).Select(c => c.Id)) + "}"}
                  Housekeepers = {"{h1}"}
                  Batches <- RecordedBatches
                  Databases <- RecordedDatabases
                  Runs <- RecordedRuns
                  MayCancel <- AnyTime
                  MaxCancels = 1000
                  MaxLost = 1000
                  MaxCrashes = 1000
                  ReportsCommit = TRUE
                  CleansUpLater = TRUE
                  SavesIfActive = TRUE
                INVARIANTS ItemsAreRight AllOrNothing NoStrandedLocks NoBackupsLeft CallersAreToldTheTruth
                CONSTRAINT Follow
                POSTCONDITION EveryRunIsAllowed
                CHECK_DEADLOCK FALSE

                """;
            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.tla"), module.ToString());
            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.cfg"), config);
        }

        private static string ToSet(IEnumerable<char> items)
        {
            return $"{{{string.Join(", ", items.Select(i => $"\"{i}\""))}}}";
        }

        // Those of requests, and then what happens to a call
        private enum Kind
        {
            AddTransaction,
            UpdateTransaction,
            ReadTransaction,
            RemoveTransaction,
            Scan,
            ReadItems,
            WriteItems,
            AddImage,
            ReadImage,
            RemoveImage,
            Crash,
            Return,
        }

        private sealed record Client(string Id, string Items, bool IsQuick)
        {
            public ImmutableList<char[]> Batches => IsQuick ? [Items.ToCharArray()] : [.. Items.Chunk(2)];

            public int Amount => 1 << (Id[1] - '1');
        }

        private sealed record Line(string By, Kind Kind, string Response, int Database)
        {
            public override string ToString()
            {
                return $"[by |-> {By}, kind |-> \"{Kind}\", response |-> \"{Response}\", database |-> {Database}]";
            }
        }

        private sealed class CrashException : Exception
        {
        }

        /// <summary>
        /// One run. Requests are made one at a time, in a random order.
        /// </summary>
        private sealed class Recording(ImmutableList<Client> clients, Dictionary<string, int> databases, int seed, CancellationToken cancellationToken)
        {
            private readonly Random _random = new(seed);
            private readonly Lock _locker = new();
            private readonly List<TaskCompletionSource> _waiting = [];
            private readonly List<Line> _lines = [];
            private readonly Dictionary<string, Client> _owners = [];
            private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>
                .Empty
                .Add("items", "id")
                .Add("transactions", TransactionAttributeName.TXID.Value)
                .Add("images", ImageAttributeName.ImageId.Value));

            public async Task<List<Line>> RunAsync()
            {
                // Transactions.tla is about items that exist
                _tables.Write([.. clients
                    .SelectMany(c => c.Items)
                    .Distinct()
                    .Select(i => new RowWrite("items", KeyOf(i), _ => true, row => new(row) { ["n"] = new() { N = "0" } }))]);

                var calls = clients.Select(CallAsync).ToList();
                var housekeeping = KeepHouseAsync(calls);
                while (!housekeeping.IsCompleted)
                {
                    if (_tables.RunAlone(() => _lines.Count >= MaxLines))
                    {
                        return _lines;
                    }

                    TaskCompletionSource? next = null;
                    lock (_locker)
                    {
                        if (_waiting.Count > 0)
                        {
                            next = _waiting[_random.Next(_waiting.Count)];
                            _waiting.Remove(next);
                        }
                    }

                    if (next == null)
                    {
                        await Task.Delay(1, cancellationToken);
                    }
                    else
                    {
                        next.SetResult();
                    }
                }

                await housekeeping;
                return _lines;
            }

            private async Task CallAsync(Client client)
            {
                var hasCrashed = false;
                using var process = new TransactionClient(_tables, TimeSpan.Zero, batchSize: 2, quick: client.IsQuick);
                process.BeforeRequest = async request =>
                {
                    if (!hasCrashed)
                    {
                        await WaitAsync();
                    }

                    lock (_locker)
                    {
                        if (!hasCrashed && _random.Next(80) == 0)
                        {
                            hasCrashed = true;
                            Record(client.Id, Kind.Crash, "none");
                        }

                        if (hasCrashed)
                        {
                            throw new CrashException();
                        }
                    }

                    ThrowIfBusy(client.Id, request);
                };
                process.AfterRequest = (request, exception) =>
                {
                    if (request is PutItemRequest { TableName: "transactions" } put)
                    {
                        _owners[put.Item[TransactionAttributeName.TXID.Value].S] = client;
                    }

                    // The response to a commit or rollback is lost
                    var isLost = exception == null && request is UpdateItemRequest update && IsDecision(update) && Chance(3);
                    Record(client.Id, GetKind(request), isLost ? "lost" : exception == null ? "ok" : "failed");
                    if (isLost)
                    {
                        throw new System.Net.Http.HttpRequestException("Lost");
                    }
                };

                string? response;
                try
                {
                    await process.Db.TransactWriteItemsAsync(
                        new TransactWriteItemsRequest
                        {
                            TransactItems = client.Items
                                .Select(i => new TransactWriteItem
                                {
                                    Update = new Update
                                    {
                                        TableName = "items",
                                        Key = KeyOf(i),
                                        UpdateExpression = "ADD n :n",
                                        ExpressionAttributeValues = new() { [":n"] = new() { N = client.Amount.ToString(CultureInfo.InvariantCulture) } },
                                    }
                                })
                                .ToList()
                        },
                        cancellationToken);
                    response = "ok";
                }
                catch (Exception)
                {
                    response = "threw";
                }

                if (!hasCrashed)
                {
                    Record(client.Id, Kind.Return, response);
                }
            }

            // One transaction at a time, as Transactions.tla has one housekeeper. Runs differ in how often it interrupts a client.
            private async Task KeepHouseAsync(List<Task> calls)
            {
                using var process = new TransactionClient(_tables, TimeSpan.Zero, batchSize: 2);
                process.BeforeRequest = async request =>
                {
                    await WaitAsync();
                    ThrowIfBusy("h1", request);
                };
                process.AfterRequest = (request, exception) => Record("h1", GetKind(request), exception == null ? "ok" : "failed");
                var oneIn = 2 << _random.Next(7);
                bool HaveFinished() => calls.All(c => c.IsCompleted);
                bool HasSomethingHappened() => _tables.RunAlone(() => _lines.Count > 0 && _lines[^1].Kind != Kind.Scan);
                while (!HaveFinished() || _tables.ReadAll("transactions").Count > 0)
                {
                    if (HaveFinished() || (HasSomethingHappened() && Chance(oneIn)))
                    {
                        await process.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(1, TimeSpan.Zero, TimeSpan.Zero), cancellationToken);
                    }
                    else
                    {
                        await WaitAsync();
                    }
                }

                await Task.WhenAll(calls);
            }

            private Task WaitAsync()
            {
                lock (_locker)
                {
                    var request = new TaskCompletionSource();
                    _waiting.Add(request);
                    return request.Task;
                }
            }

            private void ThrowIfBusy(string by, object request)
            {
                if (request is TransactWriteItemsRequest or TransactGetItemsRequest && Chance(12))
                {
                    Record(by, GetKind(request), "busy");
                    throw new TransactionCanceledException("Transaction cancelled")
                    {
                        CancellationReasons = [new CancellationReason { Code = "TransactionConflict" }]
                    };
                }
            }

            private bool Chance(int oneIn)
            {
                lock (_locker)
                {
                    return _random.Next(oneIn) == 0;
                }
            }

            private void Record(string by, Kind kind, string response)
            {
                _tables.RunAlone(() =>
                {
                    var database = GetDatabase();
                    if (!databases.TryGetValue(database, out var index))
                    {
                        index = databases.Count + 1;
                        databases.Add(database, index);
                    }

                    _lines.Add(new Line(by, kind, response, index));
                    return 0;
                });
            }

            private static Kind GetKind(object request)
            {
                return request switch
                {
                    PutItemRequest { TableName: "transactions" } => Kind.AddTransaction,
                    UpdateItemRequest { TableName: "transactions" } => Kind.UpdateTransaction,
                    GetItemRequest { TableName: "transactions" } => Kind.ReadTransaction,
                    DeleteItemRequest { TableName: "transactions" } => Kind.RemoveTransaction,
                    ScanRequest { TableName: "transactions" } => Kind.Scan,
                    TransactWriteItemsRequest write when write.TransactItems[0].Put?.TableName == "images" => Kind.AddImage,
                    GetItemRequest { TableName: "images" } => Kind.ReadImage,
                    DeleteItemRequest { TableName: "images" } => Kind.RemoveImage,
                    TransactGetItemsRequest => Kind.ReadItems,
                    TransactWriteItemsRequest => Kind.WriteItems,
                    _ => throw new NotSupportedException(request.GetType().Name),
                };
            }

            // Whether it is the one that commits or rolls back, and not one that adds a request or finishes
            private static bool IsDecision(UpdateItemRequest update)
            {
                return update.ExpressionAttributeValues.TryGetValue($":{TransactionAttributeName.FINALIZED.Value}", out var isFinal) && isFinal.S == "0";
            }

            private string GetDatabase()
            {
                var items = _tables.ReadAll("items").OrderBy(row => row["id"].S, StringComparer.Ordinal).Select(row =>
                {
                    var owner = row.TryGetValue(ItemAttributeName.TXID.Value, out var id) ? _owners[id.S].Id : "None";
                    var isApplied = row.ContainsKey(ItemAttributeName.APPLIED.Value) ? "TRUE" : "FALSE";
                    return $"{row["id"].S} |-> [val |-> {ToValue(row["n"].N)}, owner |-> {owner}, applied |-> {isApplied}]";
                });
                var transactions = _tables.ReadAll("transactions").ToDictionary(row => _owners[row[TransactionAttributeName.TXID.Value].S], row =>
                {
                    var isFinal = row[TransactionAttributeName.FINALIZED.Value].S == "1";
                    var state = row[TransactionAttributeName.STATE.Value].S switch
                    {
                        "C" => isFinal ? "Committed" : "Committing",
                        "R" => isFinal ? "RolledBack" : "RollingBack",
                        "P" => "Active",
                        var other => throw new NotSupportedException(other),
                    };
                    return $"[state |-> \"{state}\", version |-> {row[TransactionAttributeName.VERSION.Value].N}]";
                });

                // The first request makes the second version of a transaction
                var images = _tables.ReadAll("images").ToDictionary(
                    row =>
                    {
                        var id = row[ImageAttributeName.ImageId.Value].S.Split('_');
                        return (_owners[id[0]], Batch: int.Parse(id[1], CultureInfo.InvariantCulture) - 2);
                    },
                    row => JsonSerializer
                        .Deserialize(row[ImageAttributeName.ImageValue.Value].S, ItemImageStoreSerializerContext.Default.ImmutableListItemRecord)!
                        .OrderBy(image => image.Key.Key.Items["id"].S, StringComparer.Ordinal)
                        .Select(image => $"{image.Key.Key.Items["id"].S} |-> {ToValue(image.AttributeValues["n"].N)}"));

                return $"[rows |-> [{string.Join(", ", items)}], "
                    + $"txs |-> {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> {transactions.GetValueOrDefault(c, "None")}"))}, "
                    + $"images |-> {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Batches.Select((_, i) => images.TryGetValue((c, i), out var image) ? $"[{string.Join(", ", image)}]" : "None"))}>>"))}]";
            }

            private string ToValue(string? number)
            {
                var value = int.Parse(number!, CultureInfo.InvariantCulture);
                return $"{{{string.Join(", ", clients.Where(c => (value & c.Amount) != 0).Select(c => c.Id))}}}";
            }

            private static Dictionary<string, AttributeValue> KeyOf(char item)
            {
                return new() { ["id"] = new(item.ToString()) };
            }
        }
    }
}
