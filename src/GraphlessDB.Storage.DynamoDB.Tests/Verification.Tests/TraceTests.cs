/*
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
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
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
    /// Records what the library does while clients read and write the same items at once, for TLC to check that Transactions.tla
    /// allows it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class TraceTests
    {
        private const string DirectoryVariable = "GRAPHLESSDB_TRACE_DIRECTORY";
        private const string SeedVariable = "GRAPHLESSDB_TRACE_SEED";
        // As many as the library makes
        private const int BusyItemAttempts = 5;
        private const int RunCount = 80;

        // Most runs have fewer than 100. One that gets this far is going round in circles.
        private const int MaxLines = 1000;

        public TestContext TestContext { get; set; } = null!;

        // What each client does: the first letter of Update, Put, Delete, Get or Check, and then the item. A quick client's
        // are written in one request, and others in batches of 2. A client that only gets makes a read, and others a write.
        // With | between them, the client makes each request itself, and then commits. A client that starts with + commits even
        // after a request fails, and =c1 only commits the transaction of c1.
        // ?e, ?m or ?u is a condition: that the item exists, is missing, or is unwritten. >o or >n returns the old or new item.
        // Then the items that do not exist at the start, and those that each reader reads without locks: at one instant, or
        // with * in a batch. Those that are not committed are read with ~ in a batch, or with ^ at one instant.
        [TestMethod]
        [DataRow("Batches", "Ua Ub Uc;Ua Ub Uc", "", "", "")]
        [DataRow("QuickWrite", "Ua Ub Uc;Ub Uc", "c2", "", "")]
        [DataRow("ThreeClients", "Ua;Ua;Ua", "", "", "")]
        [DataRow("CreateAndDelete", "Ua Pb Dc;Da Ub Pc", "", "ab", "abc;b")]
        [DataRow("Replace", "Pa Db;Ca Ub;Da", "c3", "", "ab;a")]
        [DataRow("ReadInTransaction", "Ga Gb Gc;Ua Db Pc", "", "c", "bc")]
        [DataRow("Conditions", "Ua?u Pb?m Cc?e;Da Ub?u Uc", "", "b", "")]
        [DataRow("QuickConditions", "Ua Ub?u Dc?u;Pb Cc?u", "c2", "", "")]
        [DataRow("ReturnValues", "Ua>o|Pb>o|Dc>o;Ub>n|Dc?u>o;Pa?u>o|Db?e>o", "", "b", "")]
        [DataRow("ReadAndWrite", "Ga|Ua>n|Ga Gb|Pb>o|Gb;Gb|Db|Ga Gb|Pa", "", "b", "")]
        [DataRow("KeepGoing", "+Ua|Ub?e|Dc;+Pa>o Ub|Uc;Ub?e", "", "b", "")]
        [DataRow("Resume", "Ua>n|Db>o|Ga Gb|Pc>o;=c1;Ub Uc", "", "", "")]
        [DataRow("ResumeBatches", "Ua Pb|Dc|Ga Gb;=c1;Uc", "", "", "")]
        [DataRow("ResumeReads", "Ga Gb|Uc>n|Ga;=c1;Ua Db", "", "c", "")]
        [DataRow("BatchRead", "Ua Pb Dc;Da Ub Pc", "", "ab", "*abc;*bc")]
        [DataRow("UncommittedRead", "Ua Pb Dc;Da Ub Pc", "", "ab", "~abc;^ab;^c")]
        public async Task RunsAreRecorded(string name, string calls, string quick, string missing, string readers)
        {
            var firstSeed = Environment.GetEnvironmentVariable(SeedVariable) is { Length: > 0 } text ? int.Parse(text, CultureInfo.InvariantCulture) : 0;
            var clients = calls.Split(';').Select((own, i) => Client.Parse($"c{i + 1}", own, quick == $"c{i + 1}")).ToImmutableList();
            var scenario = new Scenario(clients, missing, [.. readers.Split(';', StringSplitOptions.RemoveEmptyEntries).Select((r, i) => Reader.Parse($"r{i + 1}", r))]);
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
            var expected = ImmutableList.Create("ok", "failed", "busy", "lost", "threw");
            foreach (var response in calls.Contains('?', StringComparison.Ordinal) ? expected.Add("refused") : expected)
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
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedBatches == {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Requests.Select(r => ToSet(r.Select(o => o.Item))))}>>"))}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedOps == {string.Join(" @@ ", clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Requests.Select(r => $"[{string.Join(", ", r.Select(o => $"{o.Item} |-> \"{o.Kind}\""))}]"))}>>"))}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedOf(c) == {ToChoice(clients.Select(c => ($"c = {c.Id}", c.Of)), "c")}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedCondition(t, r, i) == {ToChoice(GetOps(clients).Select(o => (o.Where, $"\"{o.Op.Condition}\"")), "\"None\"")}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedReturns(t, r, i) == {ToChoice(GetOps(clients).Select(o => (o.Where, $"\"{o.Op.Returns}\"")), "\"Nothing\"")}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedKind(r) == {ToChoice(readers.Select(r => ($"r = {r.Id}", $"\"{r.Kind}\"")), "\"Snapshot\"")}")
                .AppendLine(CultureInfo.InvariantCulture, $"RecordedKeepsGoing == {{{string.Join(", ", clients.Where(c => c.KeepsGoing).Select(c => c.Id))}}}")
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
                  Housekeepers = {string.Concat("{", "h1", "}")}
                  Batches <- RecordedBatches
                  Ops <- RecordedOps
                  Missing = {ToSet(scenario.Missing)}
                  Readers = {"{" + string.Join(", ", readers.Select(r => r.Id)) + "}"}
                  Reads <- RecordedReads
                  Databases <- RecordedDatabases
                  Runs <- RecordedRuns
                  Of <- RecordedOf
                  Condition <- RecordedCondition
                  Returns <- RecordedReturns
                  Kind <- RecordedKind
                  KeepsGoing <- RecordedKeepsGoing
                  MayCancel <- AnyTime
                  MaxCancels = 1000
                  MaxLost = 1000
                  MaxCrashes = 1000
                  ReportsCommit = TRUE
                  CleansUpLater = TRUE
                  SavesIfActive = TRUE
                INVARIANTS ItemsAreRight AllOrNothing NoStrandedLocks NoBackupsLeft ReadsAreRight RefusalsAreRight CallersAreToldTheTruth
                CONSTRAINT Follow
                POSTCONDITION EveryRunIsAllowed
                CHECK_DEADLOCK FALSE

                """;
            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.tla"), module.ToString());
            await File.WriteAllTextAsync(Path.Combine(directory, $"{name}.cfg"), config);
        }

        private static IEnumerable<(string Where, Op Op)> GetOps(IEnumerable<Client> clients)
        {
            return clients.SelectMany(c => c.Requests.SelectMany((r, i) => r.Select(o => ($"t = {c.Id} /\\ r = {i + 1} /\\ i = \"{o.Item}\"", o))));
        }

        private static string ToChoice(IEnumerable<(string Where, string Value)> cases, string otherwise)
        {
            return string.Concat(cases.Where(c => c.Value != otherwise).Select(c => $"IF {c.Where} THEN {c.Value} ELSE ")) + otherwise;
        }

        private static string ToSet(IEnumerable<char> items)
        {
            return $"{{{string.Join(", ", items.Select(i => $"\"{i}\""))}}}";
        }

        // Those of requests, and then what happens to a call
        private enum Kind
        {
            AddTransaction = 0,
            UpdateTransaction = 1,
            ReadTransaction = 2,
            RemoveTransaction = 3,
            Scan = 4,
            ReadItems = 5,
            WriteItems = 6,
            AddImage = 7,
            ReadImage = 8,
            RemoveImage = 9,
            Crash = 10,
            Return = 11,
        }

        // What a request does to one item
        private sealed record Op(char Item, string Kind, string Condition, string Returns)
        {
            public static Op Parse(string text)
            {
                return new Op(
                    text[1],
                    text[0] switch
                    {
                        'U' => "Update",
                        'P' => "Put",
                        'D' => "Delete",
                        'G' => "Get",
                        'C' => "Check",
                        var other => throw new NotSupportedException(other.ToString()),
                    },
                    After('?') switch
                    {
                        'e' => "Exists",
                        'm' => "Missing",
                        'u' => "Unwritten",
                        null => "None",
                        var other => throw new NotSupportedException(other.ToString()),
                    },
                    After('>') switch
                    {
                        'o' => "Old",
                        'n' => "New",
                        null => "Nothing",
                        var other => throw new NotSupportedException(other.ToString()),
                    });

                char? After(char symbol)
                {
                    return text.Contains(symbol, StringComparison.Ordinal) ? text[text.IndexOf(symbol, StringComparison.Ordinal) + 1] : null;
                }
            }
        }

        // IsOwn is whether it makes the requests of its transaction itself, and Of is whose transaction it commits
        private sealed record Client(string Id, string Of, ImmutableList<ImmutableList<Op>> Requests, bool IsQuick, bool IsOwn, bool KeepsGoing)
        {
            public ImmutableList<Op> Ops => [.. Requests.SelectMany(r => r)];

            public bool IsReading => Ops.All(o => o.Kind == "Get");

            public int Amount => 1 << (Id[1] - '1');

            public static Client Parse(string id, string text, bool isQuick)
            {
                if (text[0] == '=')
                {
                    return new Client(id, text[1..], [], false, true, false);
                }

                var isOwn = text.Contains('|', StringComparison.Ordinal);
                var requests = text.TrimStart('+').Split('|').Select(r => r.Split(' ').Select(Op.Parse).ToImmutableList()).ToImmutableList();
                return new Client(id, id, isOwn || isQuick ? requests : [.. requests[0].Chunk(2).Select(r => r.ToImmutableList())], isQuick, isOwn, text[0] == '+');
            }
        }

        // Reads without locks
        private sealed record Reader(string Id, string Items, string Kind, bool IsBatch)
        {
            public static Reader Parse(string id, string text)
            {
                return text[0] switch
                {
                    '*' => new Reader(id, text[1..], "Batch", true),
                    '~' => new Reader(id, text[1..], "Uncommitted", true),
                    '^' => new Reader(id, text[1..], "Uncommitted", false),
                    _ => new Reader(id, text, "Snapshot", false),
                };
            }
        }

        private sealed record Scenario(ImmutableList<Client> Clients, string Missing, ImmutableList<Reader> Readers);

        private sealed record Line(string By, Kind Kind, string Response, int Database, string Answer, string Items)
        {
            public override string ToString()
            {
                return $"[by |-> {By}, kind |-> \"{Kind}\", response |-> \"{Response}\", database |-> {Database}, answer |-> {Answer}, items |-> {Items}]";
            }
        }

        private sealed class CrashException : Exception
        {
            public CrashException(string message) : base(message)
            {
            }

            public CrashException(string message, Exception innerException) : base(message, innerException)
            {
            }

            public CrashException()
            {
            }
        }

        /// <summary>
        /// One run. Requests are made one at a time, in a random order.
        /// </summary>
        private sealed class Recording(Scenario scenario, Dictionary<string, int> databases, int seed, CancellationToken cancellationToken)
        {
            private readonly ImmutableList<Client> _clients = scenario.Clients;
            private readonly Random _random = new(seed);

            // In half of the runs little goes wrong, so that long transactions get far
            private readonly int _calm = seed % 2 == 0 ? 1 : 8;
            private readonly Lock _locker = new();
            private readonly List<(TaskCompletionSource Request, int From)> _waiting = [];
            private readonly List<Line> _lines = [];
            private readonly Dictionary<string, Client> _owners = [];
            private readonly ConcurrentDictionary<string, TransactionId> _begun = [];
            private readonly ConcurrentDictionary<string, int> _busy = [];
            private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>
                .Empty
                .Add("items", "id")
                .Add("transactions", TransactionAttributeName.TXID.Value)
                .Add("images", ImageAttributeName.ImageId.Value));

            public async Task<List<Line>> RunAsync()
            {
                _tables.Write([.. _clients
                    .SelectMany(c => c.Ops)
                    .Select(o => o.Item)
                    .Distinct()
                    .Except(scenario.Missing)
                    .Select(i => new RowWrite("items", KeyOf(i), _ => true, row => new(row) { ["n"] = new() { N = "0" } }))]);

                var calls = _clients.Select(CallAsync).Concat(scenario.Readers.Select(ReadAsync)).ToList();
                var housekeeping = KeepHouseAsync(calls);
                var turn = 0;
                while (!housekeeping.IsCompleted)
                {
                    if (_tables.RunAlone(() => _lines.Count >= MaxLines))
                    {
                        return _lines;
                    }

                    var next = TakeNext(++turn);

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

            // Which process makes its request. Sometimes one has to wait while the others do many things, which is when
            // locks are lost and transactions disappear.
            private TaskCompletionSource? TakeNext(int turn)
            {
                lock (_locker)
                {
                    while (_waiting.Count > 0)
                    {
                        var ready = _waiting.Where(w => w.From <= turn).ToList();
                        if (ready.Count == 0)
                        {
                            ready = [_waiting.MinBy(w => w.From)];
                        }

                        var next = ready[_random.Next(ready.Count)];
                        _waiting.Remove(next);
                        if (ready.Count == 1 || _random.Next(20) > 0)
                        {
                            return next.Request;
                        }

                        _waiting.Add((next.Request, turn + 10 + _random.Next(50)));
                    }

                    return null;
                }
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
                    Record(client.Id, GetKind(request), isLost ? "lost" : exception == null ? "ok" : "failed", items: GetItems(request));
                    if (isLost)
                    {
                        throw new System.Net.Http.HttpRequestException("Lost");
                    }
                };

                var (response, answer) =
                    client.Of != client.Id ? await ResumeAsync(client, process)
                    : client.IsOwn ? await CallOwnAsync(client, process)
                    : await CallOnceAsync(client, process);
                if (!hasCrashed && response != "none")
                {
                    Record(client.Id, Kind.Return, response, answer);
                }
            }

            private async Task<(string Response, string Answer)> CallOnceAsync(Client client, TransactionClient process)
            {
                try
                {
                    if (client.IsReading)
                    {
                        var items = new Queue<ItemResponse>((await process.Db.TransactGetItemsAsync(ToRead(client.Ops), cancellationToken)).Responses);
                        return ("ok", ToAnswer(client.Requests.Select(r => ToAnswer(r.Select(o => (o.Item, (Dictionary<string, AttributeValue>?)items.Dequeue().Item))))));
                    }

                    await process.Db.TransactWriteItemsAsync(ToWrite(client, client.Ops), cancellationToken);
                    return ("ok", "None");
                }
                catch (Exception ex)
                {
                    return ToResponse(ex, client.Ops);
                }
            }

            // As TransactWriteItemsAsync does, but for any requests
            private async Task<(string Response, string Answer)> CallOwnAsync(Client client, TransactionClient process)
            {
                TransactionId? id;
                try
                {
                    id = await process.Db.BeginTransactionAsync(cancellationToken);
                    _begun[client.Id] = id;
                }
                catch (Exception)
                {
                    return ("threw", "None");
                }

                (string Response, string Answer) failure;
                var request = client.Requests[0];
                try
                {
                    var answers = new List<string>();
                    foreach (var next in client.Requests)
                    {
                        request = next;
                        answers.Add(await RequestAsync(client, process, id, next));

                        // Now, because a wrong one matters even if the transaction then fails
                        if (ToAnswer(answers) is var soFar and not "None")
                        {
                            Record(client.Id, Kind.Return, "answered", soFar);
                        }
                    }

                    await process.Db.CommitTransactionAsync(id, cancellationToken);
                    return ("ok", ToAnswer(answers));
                }
                catch (Exception ex)
                {
                    failure = ToResponse(ex, request);
                }

                if (client.KeepsGoing)
                {
                    try
                    {
                        await process.Db.CommitTransactionAsync(id, cancellationToken);
                        return ("ok", "None");
                    }
                    catch (Exception ex)
                    {
                        failure = ToResponse(ex, null);
                    }
                }

                try
                {
                    await process.Db.RollbackTransactionAsync(id, cancellationToken);
                    return failure;
                }
                catch (TransactionCommittedException)
                {
                    return ("ok", "None");
                }
                catch (Exception ex)
                {
                    return ToResponse(ex, null);
                }
            }

            private async Task<string> RequestAsync(Client client, TransactionClient process, TransactionId id, ImmutableList<Op> ops)
            {
                if (ops.Count > 1)
                {
                    if (ops.All(o => o.Kind == "Get"))
                    {
                        var items = await process.Db.TransactGetItemsAsync(id, ToRead(ops), cancellationToken);
                        return ToAnswer(ops.Zip(items.Responses, (o, r) => (o.Item, (Dictionary<string, AttributeValue>?)r.Item)));
                    }

                    // This returns nothing if it succeeds, whatever is asked of it
                    await process.Db.TransactWriteItemsAsync(id, ToWrite(client, ops), cancellationToken);
                    return "<<>>";
                }

                var op = ops[0];
                var write = ToWrite(client, ops).TransactItems[0];
                var returns = op.Returns switch { "Old" => ReturnValue.ALL_OLD, "New" => ReturnValue.ALL_NEW, _ => ReturnValue.NONE };
                Dictionary<string, AttributeValue>? item;
                switch (op.Kind)
                {
                    case "Get":
                        item = (await process.Db.GetItemAsync(id, new GetItemRequest { TableName = "items", Key = KeyOf(op.Item) }, cancellationToken)).Item;
                        return ToAnswer([(op.Item, item)]);
                    case "Update":
                        item = (await process.Db.UpdateItemAsync(id, new UpdateItemRequest
                        {
                            TableName = "items",
                            Key = write.Update.Key,
                            UpdateExpression = write.Update.UpdateExpression,
                            ConditionExpression = write.Update.ConditionExpression,
                            ExpressionAttributeValues = write.Update.ExpressionAttributeValues,
                            ReturnValues = returns,
                            ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                        }, cancellationToken)).Attributes;
                        break;
                    case "Put":
                        item = (await process.Db.PutItemAsync(id, new PutItemRequest
                        {
                            TableName = "items",
                            Item = write.Put.Item,
                            ConditionExpression = write.Put.ConditionExpression,
                            ExpressionAttributeValues = write.Put.ExpressionAttributeValues,
                            ReturnValues = returns,
                            ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                        }, cancellationToken)).Attributes;
                        break;
                    case "Delete":
                        item = (await process.Db.DeleteItemAsync(id, new DeleteItemRequest
                        {
                            TableName = "items",
                            Key = write.Delete.Key,
                            ConditionExpression = write.Delete.ConditionExpression,
                            ExpressionAttributeValues = write.Delete.ExpressionAttributeValues,
                            ReturnValues = returns,
                            ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                        }, cancellationToken)).Attributes;
                        break;
                    default:
                        await process.Db.TransactWriteItemsAsync(id, ToWrite(client, ops), cancellationToken);
                        return "<<>>";
                }

                return op.Returns == "Nothing" ? "<<>>" : ToAnswer([(op.Item, item)]);
            }

            // Another process that commits the transaction, at any point after it has begun
            private async Task<(string Response, string Answer)> ResumeAsync(Client client, TransactionClient process)
            {
                TransactionId? id;
                for (var turns = 0; !_begun.TryGetValue(client.Of, out id) && turns < 60; turns++)
                {
                    await WaitAsync();
                }

                for (var turns = _random.Next(60); turns > 0; turns--)
                {
                    await WaitAsync();
                }

                if (id == null)
                {
                    return ("none", "None");
                }

                try
                {
                    await process.Db.ResumeTransactionAsync(id, cancellationToken);
                    await process.Db.CommitTransactionAsync(id, cancellationToken);
                    return ("ok", "None");
                }
                catch (Exception ex)
                {
                    return ToResponse(ex, null);
                }
            }

            // What a caller can tell from an exception, and the items it was given if a condition of these failed
            private (string Response, string Answer) ToResponse(Exception exception, ImmutableList<Op>? ops)
            {
                var failed = exception switch
                {
                    ConditionalCheckFailedException one => [(Index: 0, one.Item)],
                    TransactionCanceledException many => [.. many
                        .CancellationReasons
                        .Select((r, i) => (Index: i, r.Item, r.Code))
                        .Where(r => r.Code == "ConditionalCheckFailed")
                        .Select(r => (r.Index, r.Item))],
                    _ => ImmutableList<(int Index, Dictionary<string, AttributeValue> Item)>.Empty,
                };
                return exception is TransactionNotFoundException ? ("unknown", "None")
                    : failed.IsEmpty ? ("threw", "None")
                    : ("refused", ops == null ? "None" : ToAnswer(failed.Select(f => (ops[f.Index].Item, (Dictionary<string, AttributeValue>?)f.Item))));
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
                        Record(reader.Id, GetKind(request), exception == null ? "ok" : "failed", items: GetItems(request));
                    }
                };

                process.IsUnprocessed = request =>
                {
                    var isUnprocessed = Chance(6);
                    if (isUnprocessed)
                    {
                        Record(reader.Id, Kind.ReadItems, "skipped", items: GetItems(request));
                    }

                    return isUnprocessed;
                };

                // At any point in the run
                for (var turns = _random.Next(50); turns > 0; turns--)
                {
                    await WaitAsync();
                }

                var response = "ok";
                var answer = "None";
                try
                {
                    answer = await ReadItemsAsync(reader, process);
                }
                catch (Exception)
                {
                    response = "threw";
                }

                Record(reader.Id, Kind.Return, response, answer);
            }

            private async Task<string> ReadItemsAsync(Reader reader, TransactionClient process)
            {
                var isolationLevel = reader.Kind == "Uncommitted" ? IsolationLevel.UnCommitted : IsolationLevel.Committed;
                if (reader.IsBatch)
                {
                    // Not through Db, which refuses batch reads at an isolation level
                    var batch = await process.Reads(isolationLevel).BatchGetItemAsync(
                        new BatchGetItemRequest { RequestItems = new() { ["items"] = new() { Keys = [.. reader.Items.Select(KeyOf)], ConsistentRead = true } } },
                        cancellationToken);

                    // Those that do not exist are left out, and so are those that the caller has to ask for again
                    var unprocessed = batch.UnprocessedKeys.TryGetValue("items", out var keys) ? keys.Keys.Select(k => k["id"].S[0]).ToHashSet() : [];
                    var items = batch.Responses["items"].ToDictionary(i => i["id"].S[0]);
                    return ToAnswer(reader.Items.Where(i => !unprocessed.Contains(i)).Select(i => (i, items.GetValueOrDefault(i))));
                }

                if (reader.Items.Length == 1)
                {
                    var request = new GetItemRequest { TableName = "items", Key = KeyOf(reader.Items[0]), ConsistentRead = true };
                    return ToAnswer([(reader.Items[0], (await process.Db.GetItemAsync(isolationLevel, request, cancellationToken)).Item)]);
                }

                var response = await process.Db.TransactGetItemsAsync(isolationLevel, ToRead(reader.Items), cancellationToken);
                return ToAnswer(reader.Items.Zip(response.Responses, (i, r) => (i, (Dictionary<string, AttributeValue>?)r.Item)));
            }

            private static TransactGetItemsRequest ToRead(IEnumerable<Op> ops)
            {
                return ToRead(ops.Select(o => o.Item));
            }

            private static TransactGetItemsRequest ToRead(IEnumerable<char> items)
            {
                return new TransactGetItemsRequest
                {
                    TransactItems = [.. items.Select(i => new TransactGetItem { Get = new Get { TableName = "items", Key = KeyOf(i) } })]
                };
            }

            private static TransactWriteItemsRequest ToWrite(Client client, IEnumerable<Op> ops)
            {
                return new TransactWriteItemsRequest { TransactItems = [.. ops.Select(o => ToWrite(client, o))] };
            }

            private static TransactWriteItem ToWrite(Client client, Op op)
            {
                var amount = new AttributeValue { N = client.Amount.ToString(CultureInfo.InvariantCulture) };
                var condition = op.Condition switch
                {
                    "Exists" => "attribute_exists(id)",
                    "Missing" => "attribute_not_exists(id)",
                    "Unwritten" => "n = :zero",
                    _ => op.Kind == "Check" ? "attribute_not_exists(never)" : null,
                };
                var values = new Dictionary<string, AttributeValue>();
                if (op.Condition == "Unwritten")
                {
                    values.Add(":zero", new() { N = "0" });
                }

                var all = ReturnValuesOnConditionCheckFailure.ALL_OLD;
                return op.Kind switch
                {
                    "Update" => new()
                    {
                        Update = new()
                        {
                            TableName = "items",
                            Key = KeyOf(op.Item),
                            UpdateExpression = "ADD n :n",
                            ConditionExpression = condition,
                            ExpressionAttributeValues = new(values) { [":n"] = amount },
                            ReturnValuesOnConditionCheckFailure = all,
                        }
                    },
                    "Put" => new()
                    {
                        Put = new()
                        {
                            TableName = "items",
                            Item = new(KeyOf(op.Item)) { ["n"] = amount },
                            ConditionExpression = condition,
                            ExpressionAttributeValues = values,
                            ReturnValuesOnConditionCheckFailure = all,
                        }
                    },
                    "Delete" => new()
                    {
                        Delete = new() { TableName = "items", Key = KeyOf(op.Item), ConditionExpression = condition, ExpressionAttributeValues = values, ReturnValuesOnConditionCheckFailure = all }
                    },
                    "Check" => new()
                    {
                        ConditionCheck = new() { TableName = "items", Key = KeyOf(op.Item), ConditionExpression = condition, ExpressionAttributeValues = values, ReturnValuesOnConditionCheckFailure = all }
                    },
                    "Get" => new(),
                    var other => throw new NotSupportedException(other),
                };
            }

            // Those of each request, leaving out any that returned nothing
            private static string ToAnswer(IEnumerable<string> requests)
            {
                var answers = requests.Select((a, i) => (Text: $"{i + 1} :> {a}", IsEmpty: a == "<<>>")).Where(a => !a.IsEmpty).Select(a => a.Text).ToList();
                return answers.Count == 0 ? "None" : string.Join(" @@ ", answers);
            }

            private string ToAnswer(IEnumerable<(char Item, Dictionary<string, AttributeValue>? Value)> items)
            {
                var values = items.Select(i => $"{i.Item} |-> {ToAnswer(i.Value)}").ToList();
                return values.Count == 0 ? "<<>>" : $"[{string.Join(", ", values)}]";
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
                        Record("h1", GetKind(request), exception == null ? "ok" : "failed", items: GetItems(request));
                    }
                };
                var oneIn = 2 << _random.Next(7);
                bool HaveFinished()
                {
                    return calls.All(c => c.IsCompleted);
                }

                bool HasSomethingHappened()
                {
                    return _tables.RunAlone(() => _lines.Count > 0 && _lines[^1].Kind != Kind.Scan);
                }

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
                    _waiting.Add((request, 0));
                    return request.Task;
                }
            }

            private void ThrowIfBusy(string by, object request)
            {
                // A write of one item is refused if a transaction is writing it
                if (request is PutItemRequest { TableName: "items" } or UpdateItemRequest { TableName: "items" } && IsBusy(by))
                {
                    Record(by, GetKind(request), "busy");
                    throw new TransactionConflictException("Transaction is ongoing for the item");
                }

                if (request is TransactWriteItemsRequest or TransactGetItemsRequest && IsBusy(by))
                {
                    Record(by, GetKind(request), "busy");
                    throw new TransactionCanceledException("Transaction cancelled")
                    {
                        CancellationReasons = [new CancellationReason { Code = "TransactionConflict" }]
                    };
                }
            }

            // An item is often busy once, and sometimes for so long that the client gives up
            private bool IsBusy(string by)
            {
                if (_busy.GetValueOrDefault(by) > 0)
                {
                    _busy[by]--;
                    return true;
                }

                if (!Chance(12))
                {
                    return false;
                }

                _busy[by] = Chance(4) ? BusyItemAttempts - 1 : 0;
                return true;
            }

            private bool Chance(int oneIn)
            {
                lock (_locker)
                {
                    return _random.Next(oneIn * _calm) == 0;
                }
            }

            private void Record(string by, Kind kind, string response, string answer = "None", string items = "{}")
            {
                _tables.RunAlone(() =>
                {
                    var database = GetDatabase();
                    if (!databases.TryGetValue(database, out var index))
                    {
                        index = databases.Count + 1;
                        databases.Add(database, index);
                    }

                    _lines.Add(new Line(by, kind, response, index, answer, items));
                    return 0;
                });
            }

            // It asks for the name of the key, which does not change, so it is not recorded
            private static bool IsAboutTheTable(object request)
            {
                return request is DescribeTableRequest;
            }

            // Those that it reads or writes, so that TLC does not have to try each possibility.
            private static string GetItems(object request)
            {
                return ToSet((request switch
                {
                    BatchGetItemRequest batch => batch.RequestItems["items"].Keys,
                    TransactGetItemsRequest many => many.TransactItems.Select(i => i.Get.Key),
                    GetItemRequest { TableName: "items" } one => [one.Key],
                    TransactWriteItemsRequest write when GetKind(write) == Kind.WriteItems => write
                        .TransactItems
                        .Where(i => (i.Put?.TableName ?? i.Update?.TableName ?? i.Delete?.TableName ?? i.ConditionCheck?.TableName) == "items")
                        .Select(i => i.Put?.Item ?? i.Update?.Key ?? i.Delete?.Key ?? i.ConditionCheck.Key),
                    _ => [],
                }).Select(k => k["id"].S[0]));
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
                    TransactGetItemsRequest or BatchGetItemRequest or GetItemRequest { TableName: "items" } => Kind.ReadItems,
                    TransactWriteItemsRequest or PutItemRequest { TableName: "items" } or UpdateItemRequest { TableName: "items" } => Kind.WriteItems,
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
                var items = _clients.SelectMany(c => c.Ops).Select(o => o.Item).Distinct().Order().Select(item =>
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
                    + $"images |-> {string.Join(" @@ ", _clients.Select(c => $"{c.Id} :> <<{string.Join(", ", c.Requests.Select((_, i) => images.TryGetValue((c, i), out var image) ? $"[{string.Join(", ", image)}]" : "None"))}>>"))}]";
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
