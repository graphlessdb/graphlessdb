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
    /// Records what the library does while clients read and write the same items at once, for TLC to check that Transactions.tla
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

        // What each client does: the first letter of Update, Put, Delete, Get or Check, and then the item. A quick client's
        // are written in one request, and others in batches of 2. A client that only gets makes a read, and others a write.
        // Then the items that do not exist at the start, and those that each reader reads without locks.
        [TestMethod]
        [DataRow("Batches", "Ua Ub Uc;Ua Ub Uc", "", "", "")]
        [DataRow("QuickWrite", "Ua Ub Uc;Ub Uc", "c2", "", "")]
        [DataRow("ThreeClients", "Ua;Ua;Ua", "", "", "")]
        [DataRow("CreateAndDelete", "Ua Pb Dc;Da Ub Pc", "", "ab", "abc;b")]
        [DataRow("Replace", "Pa Db;Ca Ub;Da", "c3", "", "ab;a")]
        [DataRow("ReadInTransaction", "Ga Gb Gc;Ua Db Pc", "", "c", "bc")]
        public async Task RunsAreRecorded(string name, string calls, string quick, string missing, string readers)
        {
            var firstSeed = Environment.GetEnvironmentVariable(SeedVariable) is { Length: > 0 } text ? int.Parse(text, CultureInfo.InvariantCulture) : 0;
            var clients = calls.Split(';').Select((own, i) => new Client($"c{i + 1}", [.. own.Split(' ')], quick == $"c{i + 1}")).ToImmutableList();
            var scenario = new Scenario(clients, missing, [.. readers.Split(';', StringSplitOptions.RemoveEmptyEntries).Select((r, i) => new Reader($"r{i + 1}", r))]);
            var databases = new Dictionary<string, int>();
            var runs = new List<List<Line>>();
            for (var seed = firstSeed; seed < firstSeed + RunCount; seed++)
            {
                runs.Add(await new Recording(scenario, databases, seed, TestContext.CancellationTokenSource.Token).RunAsync());
            }

            // Before anything is asserted, as TLC may be able to say what went wrong
            if (Environment.GetEnvironmentVariable(DirectoryVariable) is { Length: > 0 } directory)
            {
                await WriteAsync(directory, $"Trace{name}", scenario, databases, runs);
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
            string directory, string name, Scenario scenario, Dictionary<string, int> databases, List<List<Line>> runs)
        {
            var clients = scenario.Clients;
            var readers = scenario.Readers;
            // Without TLCEval, TLC works out all of the runs again whenever it looks at one line
            var ids = string.Join(", ", clients.Select(c => c.Id));
            var names = clients.Select(c => c.Id).Concat(readers.Select(r => r.Id)).Append("h1").ToImmutableList();
            var module = new StringBuilder()
                .AppendLine(CultureInfo.InvariantCulture, $"---- MODULE {name} ----")
                .AppendLine("EXTENDS TraceTransactions")
                .AppendLine(CultureInfo.InvariantCulture, $"CONSTANTS {string.Join(", ", names)}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedBatches == {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Batches.Select(ToSet))}>>"))}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedOps == {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> [{string.Join(", ", c.Items.Select(i => $"{i} |-> \"{c.OpOn(i)}\""))}]"))}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedReads == {(readers.IsEmpty ? "<<>>" : string.Join(" @@ ", readers.Select(r => $"{r.Id} :> {ToSet(r.Items)}")))}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedDatabases == TLCEval(<<\n{string.Join(",\n", databases.OrderBy(d => d.Value).Select(d => d.Key))}>>)")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedRuns == TLCEval(<<\n{string.Join(",\n", runs.Select(run => $"<<{string.Join(",\n", run)}>>"))}>>)")
                .AppendLine("====");
            var config = $"""
                \* Module: {name}
                SPECIFICATION TraceSpec
                CONSTANTS
                  {string.Join("  ", names.Select(id => $"{id} = {id}"))}  None = None  defaultInitValue = None
                  Clients = {ids.Insert(0, "{") + "}"}
                  Quick = {"{" + string.Join(", ", clients.Where(c => c.IsQuick).Select(c => c.Id)) + "}"}
                  Housekeepers = {"{h1}"}
                  Batches <- RecordedBatches
                  Ops <- RecordedOps
                  Missing = {ToSet(scenario.Missing)}
                  Readers = {"{" + string.Join(", ", readers.Select(r => r.Id)) + "}"}
                  Reads <- RecordedReads
                  Databases <- RecordedDatabases
                  Runs <- RecordedRuns
                  MayCancel <- AnyTime
                  MaxCancels = 1000
                  MaxLost = 1000
                  MaxCrashes = 1000
                  ReportsCommit = TRUE
                  CleansUpLater = TRUE
                  SavesIfActive = TRUE
                INVARIANTS ItemsAreRight AllOrNothing NoStrandedLocks NoBackupsLeft ReadsAreRight CallersAreToldTheTruth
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

        private sealed record Client(string Id, ImmutableList<string> Calls, bool IsQuick)
        {
            public ImmutableList<char> Items => [.. Calls.Select(c => c[1])];

            public ImmutableList<char[]> Batches => IsQuick ? [[.. Items]] : [.. Items.Chunk(2)];

            public bool IsReading => Calls.All(c => c[0] == 'G');

            public int Amount => 1 << (Id[1] - '1');

            public string OpOn(char item)
            {
                return Calls.Single(c => c[1] == item)[0] switch
                {
                    'U' => "Update",
                    'P' => "Put",
                    'D' => "Delete",
                    'G' => "Get",
                    'C' => "Check",
                    var other => throw new NotSupportedException(other.ToString()),
                };
            }
        }

        // Reads committed values, without locks
        private sealed record Reader(string Id, string Items);

        private sealed record Scenario(ImmutableList<Client> Clients, string Missing, ImmutableList<Reader> Readers);

        private sealed record Line(string By, Kind Kind, string Response, int Database, string Answer)
        {
            public override string ToString()
            {
                return $"[by |-> {By}, kind |-> \"{Kind}\", response |-> \"{Response}\", database |-> {Database}, answer |-> {Answer}]";
            }
        }

        private sealed class CrashException : Exception
        {
        }

        /// <summary>
        /// One run. Requests are made one at a time, in a random order.
        /// </summary>
        private sealed class Recording(Scenario scenario, Dictionary<string, int> databases, int seed, CancellationToken cancellationToken)
        {
            private readonly ImmutableList<Client> _clients = scenario.Clients;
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
                _tables.Write([.. _clients
                    .SelectMany(c => c.Items)
                    .Distinct()
                    .Except(scenario.Missing)
                    .Select(i => new RowWrite("items", KeyOf(i), _ => true, row => new(row) { ["n"] = new() { N = "0" } }))]);

                var calls = _clients.Select(CallAsync).Concat(scenario.Readers.Select(ReadAsync)).ToList();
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
                    if (IsAboutTheTable(request))
                    {
                        return;
                    }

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
                    if (IsAboutTheTable(request))
                    {
                        return;
                    }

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

                var response = "ok";
                var answer = "None";
                try
                {
                    if (client.IsReading)
                    {
                        var items = await process.Db.TransactGetItemsAsync(ToRead(client.Items), cancellationToken);
                        answer = ToAnswer(client.Items, items);
                    }
                    else
                    {
                        await process.Db.TransactWriteItemsAsync(
                            new TransactWriteItemsRequest { TransactItems = [.. client.Items.Select(i => ToWrite(client, i))] }, cancellationToken);
                    }
                }
                catch (Exception)
                {
                    response = "threw";
                }

                if (!hasCrashed)
                {
                    Record(client.Id, Kind.Return, response, answer);
                }
            }

            private async Task ReadAsync(Reader reader)
            {
                using var process = new TransactionClient(_tables, TimeSpan.Zero, batchSize: 2);
                process.BeforeRequest = async request =>
                {
                    if (IsAboutTheTable(request))
                    {
                        return;
                    }

                    await WaitAsync();
                    ThrowIfBusy(reader.Id, request);
                };
                process.AfterRequest = (request, exception) =>
                {
                    if (!IsAboutTheTable(request))
                    {
                        Record(reader.Id, GetKind(request), exception == null ? "ok" : "failed");
                    }
                };

                // At any point in the run
                for (var turns = _random.Next(20); turns > 0; turns--)
                {
                    await WaitAsync();
                }

                var response = "ok";
                var answer = "None";
                try
                {
                    var items = reader.Items.Length > 1
                        ? await process.Db.TransactGetItemsAsync(IsolationLevel.Committed, ToRead(reader.Items), cancellationToken)
                        : new TransactGetItemsResponse
                        {
                            Responses =
                            [
                                new ItemResponse
                                {
                                    Item = (await process.Db.GetItemAsync(
                                        IsolationLevel.Committed,
                                        new GetItemRequest { TableName = "items", Key = KeyOf(reader.Items[0]), ConsistentRead = true },
                                        cancellationToken)).Item
                                }
                            ]
                        };
                    answer = ToAnswer(reader.Items, items);
                }
                catch (Exception)
                {
                    response = "threw";
                }

                Record(reader.Id, Kind.Return, response, answer);
            }

            private static TransactGetItemsRequest ToRead(IEnumerable<char> items)
            {
                return new TransactGetItemsRequest
                {
                    TransactItems = [.. items.Select(i => new TransactGetItem { Get = new Get { TableName = "items", Key = KeyOf(i) } })]
                };
            }

            private static TransactWriteItem ToWrite(Client client, char item)
            {
                var amount = new AttributeValue { N = client.Amount.ToString(CultureInfo.InvariantCulture) };
                return client.OpOn(item) switch
                {
                    "Update" => new TransactWriteItem
                    {
                        Update = new Update
                        {
                            TableName = "items",
                            Key = KeyOf(item),
                            UpdateExpression = "ADD n :n",
                            ExpressionAttributeValues = new() { [":n"] = amount },
                        }
                    },
                    "Put" => new TransactWriteItem { Put = new Put { TableName = "items", Item = new(KeyOf(item)) { ["n"] = amount } } },
                    "Delete" => new TransactWriteItem { Delete = new Delete { TableName = "items", Key = KeyOf(item) } },
                    "Check" => new TransactWriteItem
                    {
                        ConditionCheck = new ConditionCheck { TableName = "items", Key = KeyOf(item), ConditionExpression = "attribute_not_exists(never)" }
                    },
                    var other => throw new NotSupportedException(other),
                };
            }

            private string ToAnswer(IEnumerable<char> items, TransactGetItemsResponse response)
            {
                return $"[{string.Join(", ", items.Zip(response.Responses).Select(r => $"{r.First} |-> {ToAnswer(r.Second.Item)}"))}]";
            }

            // A row that is only there to be locked must not be returned, so is not taken for an item that does not exist
            private string ToAnswer(Dictionary<string, AttributeValue>? item)
            {
                return item?.Count > 0 && !item.ContainsKey("n") ? "{\"only its key\"}" : ToValue(item);
            }

            // One transaction at a time, as Transactions.tla has one housekeeper. Runs differ in how often it interrupts a client.
            private async Task KeepHouseAsync(List<Task> calls)
            {
                using var process = new TransactionClient(_tables, TimeSpan.Zero, batchSize: 2);
                process.BeforeRequest = async request =>
                {
                    if (IsAboutTheTable(request))
                    {
                        return;
                    }

                    await WaitAsync();
                    ThrowIfBusy("h1", request);
                };
                process.AfterRequest = (request, exception) =>
                {
                    if (!IsAboutTheTable(request))
                    {
                        Record("h1", GetKind(request), exception == null ? "ok" : "failed");
                    }
                };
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

            private void Record(string by, Kind kind, string response, string answer = "None")
            {
                _tables.RunAlone(() =>
                {
                    var database = GetDatabase();
                    if (!databases.TryGetValue(database, out var index))
                    {
                        index = databases.Count + 1;
                        databases.Add(database, index);
                    }

                    _lines.Add(new Line(by, kind, response, index, answer));
                    return 0;
                });
            }

            // It asks for the name of the key, which does not change, so it is not recorded
            private static bool IsAboutTheTable(object request)
            {
                return request is DescribeTableRequest;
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
                    TransactGetItemsRequest or GetItemRequest { TableName: "items" } => Kind.ReadItems,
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
                var rows = _tables.ReadAll("items").ToDictionary(row => row["id"].S);
                var items = _clients.SelectMany(c => c.Items).Distinct().Order().Select(item =>
                {
                    var row = rows.GetValueOrDefault(item.ToString(), []);
                    var owner = row.TryGetValue(ItemAttributeName.TXID.Value, out var id) ? _owners[id.S].Id : "None";
                    var isApplied = row.ContainsKey(ItemAttributeName.APPLIED.Value) ? "TRUE" : "FALSE";
                    var isTransient = row.ContainsKey(ItemAttributeName.TRANSIENT.Value) ? "TRUE" : "FALSE";
                    return $"{item} |-> [val |-> {ToValue(row)}, owner |-> {owner}, applied |-> {isApplied}, transient |-> {isTransient}]";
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
                    + $"txs |-> {string.Join(" @@ ", _clients.Select(c => $"{c.Id} :> {transactions.GetValueOrDefault(c, "None")}"))}, "
                    + $"images |-> {string.Join(" @@ ", _clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Batches.Select((_, i) => images.TryGetValue((c, i), out var image) ? $"[{string.Join(", ", image)}]" : "None"))}>>"))}]";
            }

            // An item that exists has a number, and a row without one is only there to be locked
            private string ToValue(Dictionary<string, AttributeValue>? item)
            {
                return item?.TryGetValue("n", out var number) == true ? ToValue(number.N) : "None";
            }

            private string ToValue(string? number)
            {
                var value = int.Parse(number!, CultureInfo.InvariantCulture);
                return $"{{{string.Join(", ", _clients.Where(c => (value & c.Amount) != 0).Select(c => c.Id))}}}";
            }

            private static Dictionary<string, AttributeValue> KeyOf(char item)
            {
                return new() { ["id"] = new(item.ToString()) };
            }
        }
    }
}
