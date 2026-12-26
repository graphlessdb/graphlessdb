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
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Domain.Graph;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.DynamoDB;
using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// The exact requests that the store makes of DynamoDB. The tests of its contract say that what comes back is right, but
    /// only against a database that is never behind, busy or asked to count what it does.
    /// </summary>
    [TestClass]
    public sealed class StoreRequestTests
    {
        private const string Bad = "\ud800";
        private const string Good = "\ufffd";
        private const string IsNew = "attribute_not_exists(Subject)";
        private const string Exists = "attribute_exists(Subject)";
        private const string IsNodeVersion = Exists + " AND #VersionDetail.#NodeVersion = :NodeVersion";
        private const string IsEdgesVersion = Exists + " AND #VersionDetail.#AllEdgesVersion = :AllEdgesVersion";
        private const string IsVersion = IsNodeVersion + " AND #VersionDetail.#AllEdgesVersion = :AllEdgesVersion";
        private const string Detail = "#VersionDetail=VersionDetail";
        private const string Node = "#NodeVersion=NodeVersion";
        private const string Edges = "#AllEdgesVersion=AllEdgesVersion";

        private readonly List<string> _requests = [];
        private readonly List<string> _messages = [];
        private readonly List<RDFTripleStoreConsumedCapacity> _capacities = [];

        private AmazonDynamoDBRDFTripleStore Store(Func<object, object> answer, bool tracksCapacity = false)
        {
            var client = Fake.Of<IAmazonDynamoDBWithTransactions>((_, args) =>
            {
                _requests.Add(Show(args[0]!));
                var response = answer(args[0]!);
                return args[0] switch
                {
                    GetItemRequest => throw new NotSupportedException(),
                    BatchGetItemRequest => Task.FromResult((BatchGetItemResponse)response),
                    BatchWriteItemRequest => Task.FromResult((BatchWriteItemResponse)response),
                    QueryRequest => Task.FromResult((QueryResponse)response),
                    ScanRequest => Task.FromResult((ScanResponse)response),
                    RunHouseKeepingRequest => Task.FromResult((RunHouseKeepingResponse)response),
                    TransactWriteItemsRequest => response is Exception ex ? Task.FromException<TransactWriteItemsResponse>(ex) : Task.FromResult((TransactWriteItemsResponse)response),
                    _ => throw new NotSupportedException(),
                };
            });
            var capacity = Fake.Of<IRDFTripleStoreConsumedCapacity>((_, args) =>
            {
                _capacities.Add((RDFTripleStoreConsumedCapacity)args[0]!);
                return null;
            });
            return new AmazonDynamoDBRDFTripleStore(
                Fake.Options(new RDFTripleStoreOptions { TrackConsumedCapacity = tracksCapacity }), client, new AmazonDynamoDBRDFTripleItemService(), capacity, new Logger(_messages));
        }

        private static string Show(Dictionary<string, AttributeValue>? values)
        {
            return string.Join(",", (values ?? []).OrderBy(v => v.Key, StringComparer.Ordinal).Select(v => $"{v.Key}={v.Value.S ?? v.Value.N}"));
        }

        private static string Show(Dictionary<string, string>? names)
        {
            return string.Join(",", (names ?? []).OrderBy(v => v.Key, StringComparer.Ordinal).Select(v => $"{v.Key}={v.Value}"));
        }

        private static string Show(object request)
        {
            return request switch
            {
                QueryRequest r => $"query {r.TableName} [{r.IndexName}] {r.KeyConditionExpression} [{Show(r.ExpressionAttributeNames)}] [{Show(r.ExpressionAttributeValues)}] from [{Show(r.ExclusiveStartKey)}] limit {r.Limit} forward {r.ScanIndexForward} consistent {r.ConsistentRead} {r.ReturnConsumedCapacity}",
                ScanRequest r => $"scan {r.TableName} from [{Show(r.ExclusiveStartKey)}] limit {r.Limit} consistent {r.ConsistentRead} {r.ReturnConsumedCapacity}",
                BatchGetItemRequest r => $"get {string.Join(" ", r.RequestItems.Select(t => $"{t.Key} {t.Value.Keys.Count} from {Show(t.Value.Keys[0])} consistent {t.Value.ConsistentRead}"))} {r.ReturnConsumedCapacity}",
                BatchWriteItemRequest r => $"write {string.Join(" ", r.RequestItems.OrderBy(t => t.Key).Select(t => $"{t.Key} {t.Value.Count} from {Show(t.Value[0].DeleteRequest.Key)}"))} {r.ReturnConsumedCapacity}",
                RunHouseKeepingRequest r => $"housekeeping {r.Limit} {r.RollbackAfterDuration} {r.DeleteAfterDuration}",
                TransactWriteItemsRequest r => $"write {r.ClientRequestToken} {r.ReturnConsumedCapacity}: {string.Join("; ", r.TransactItems.Select(Show))}",
                _ => throw new NotSupportedException(),
            };
        }

        private static string Show(TransactWriteItem item)
        {
            return item switch
            {
                { Put: { } p } => $"put {p.TableName} {p.Item["Subject"].S}{p.Item["Predicate"].S} if {p.ConditionExpression} [{Show(p.ExpressionAttributeNames)}] [{Show(p.ExpressionAttributeValues)}]",
                { Delete: { } d } => $"delete {d.TableName} {Show(d.Key)} if {d.ConditionExpression} [{Show(d.ExpressionAttributeNames)}] [{Show(d.ExpressionAttributeValues)}]",
                { Update: { } u } => $"{u.UpdateExpression} in {u.TableName} {Show(u.Key)} if {u.ConditionExpression} [{Show(u.ExpressionAttributeNames)}] [{Show(u.ExpressionAttributeValues)}]",
                { ConditionCheck: { } c } => $"check {c.TableName} {Show(c.Key)} if {c.ConditionExpression} [{Show(c.ExpressionAttributeNames)}] [{Show(c.ExpressionAttributeValues)}]",
                _ => throw new NotSupportedException(),
            };
        }

        private void AssertRequests(params string[] expected)
        {
            Assert.AreEqual(string.Join("\n", expected), string.Join("\n", _requests));
            _requests.Clear();
        }

        private void AssertCapacity(double units, double read, double write)
        {
            Assert.AreEqual(new RDFTripleStoreConsumedCapacity(units, read, write), _capacities.Single());
            _capacities.Clear();
        }

        private static ConsumedCapacity Capacity(int n)
        {
            return new() { CapacityUnits = n, ReadCapacityUnits = 10 * n, WriteCapacityUnits = 100 * n };
        }

        private static RDFTriple Item(string subject)
        {
            return new(subject, "p", " ", "", "0", null);
        }

        private static Dictionary<string, AttributeValue> Row(string subject)
        {
            return new AmazonDynamoDBRDFTripleItemService().ToAttributeMap(Item(subject));
        }

        private static RDFTripleKey Key(string subject)
        {
            return new(subject, "p");
        }

        private static string From(string subject)
        {
            return $"Predicate=p,Subject={subject}";
        }

        [TestMethod]
        public async Task QueriesSayWhichItemsTheyAreFor()
        {
            var store = Store(_ => new QueryResponse { Items = [] });
            await store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest("t", "s", "", null, true, 5, true, false), default);
            await store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest("t", "s", "x", Key("k"), false, 5, false, false), default);
            AssertRequests(
                "query t [] #Subject = :Subject [#Subject=Subject] [:Subject=s] from [] limit 6 forward True consistent True NONE",
                "query t [] #Subject = :Subject AND begins_with(#Predicate, :Predicate) [#Predicate=Predicate,#Subject=Subject] [:Predicate=x,:Subject=s] from [Predicate=p,Subject=k] limit 6 forward False consistent False NONE");

            // An index cannot be read consistently
            await store.QueryRDFTriplesByPartitionAndPredicateAsync(new QueryRDFTriplesByPartitionAndPredicateRequest("t", "0", "", null, true, 5, true, false), default);
            await store.QueryRDFTriplesByPartitionAndPredicateAsync(
                new QueryRDFTriplesByPartitionAndPredicateRequest("t", "0", "x", new RDFTripleKeyWithPartition("k", "p", "0"), false, 5, false, false), default);
            AssertRequests(
                "query t [tByPredicate] #Partition = :Partition [#Partition=Partition] [:Partition=0] from [] limit 6 forward True consistent False NONE",
                "query t [tByPredicate] #Partition = :Partition AND begins_with(#Predicate, :Predicate) [#Partition=Partition,#Predicate=Predicate] [:Partition=0,:Predicate=x] from [Partition=0,Predicate=p,Subject=k] limit 6 forward False consistent False NONE");
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task PagesAreReadUntilThereIsOneMoreItemThanWasAskedFor(bool isScan)
        {
            var page = 0;
            var store = Store(_ =>
            {
                // One of the first page is only a lock
                page++;
                var locked = Row("locked");
                locked.Add(ItemAttributeName.TRANSIENT.Value, new AttributeValue("1"));
                List<Dictionary<string, AttributeValue>> items = page == 1 ? [Row("a"), locked] : [Row("b"), Row("c")];
                var last = new Dictionary<string, AttributeValue> { ["Subject"] = new($"{page}") };
                return isScan
                    ? new ScanResponse { Items = items, LastEvaluatedKey = last, ConsumedCapacity = Capacity(page) }
                    : new QueryResponse { Items = items, LastEvaluatedKey = last, ConsumedCapacity = Capacity(page) };
            }, true);
            var (found, hasNextPage) = (ImmutableList<RDFTriple>.Empty, false);
            if (isScan)
            {
                var response = await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest("t", Key("k"), 2, true, false), default);
                (found, hasNextPage) = (response.Items, response.HasNextPage);
                AssertRequests(
                    "scan t from [Predicate=p,Subject=k] limit 3 consistent True TOTAL",
                    "scan t from [Subject=1] limit 2 consistent True TOTAL");
            }
            else
            {
                var response = await store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest("t", "s", "", Key("k"), true, 2, true, false), default);
                (found, hasNextPage) = (response.Items, response.HasNextPage);
                const string Query = "query t [] #Subject = :Subject [#Subject=Subject] [:Subject=s]";
                AssertRequests(
                    $"{Query} from [Predicate=p,Subject=k] limit 3 forward True consistent True TOTAL",
                    $"{Query} from [Subject=1] limit 2 forward True consistent True TOTAL");
            }

            Assert.AreEqual("a b", string.Join(" ", found.Select(i => i.Subject)));
            Assert.IsTrue(hasNextPage);
            AssertCapacity(3, 30, 300);
        }

        [TestMethod]
        [DataRow(2, 3)]
        [DataRow(int.MaxValue, int.MaxValue)]
        public async Task TheLastPageHasNoNext(int limit, int expected)
        {
            var store = Store(_ => new ScanResponse { Items = [Row("a"), Row("b")], LastEvaluatedKey = [] });
            var response = await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest("t", null, limit, false, false), default);
            Assert.AreEqual((2, false), (response.Items.Count, response.HasNextPage));
            AssertRequests($"scan t from [] limit {expected} consistent False NONE");
        }

        [TestMethod]
        public async Task ItemsAreReadOnceInBatchesOfAHundred()
        {
            var isBusy = true;
            var store = Store(request =>
            {
                var (table, items) = ((BatchGetItemRequest)request).RequestItems.Single();
                var response = new BatchGetItemResponse { Responses = new() { [table] = [.. items.Keys.Where(k => k["Subject"].S != "none").Select(k => Row(k["Subject"].S))] }, ConsumedCapacity = [Capacity(1), Capacity(1)] };
                if (isBusy && items.Keys.Count == 100)
                {
                    isBusy = false;
                    response.Responses[table].RemoveAt(99);
                    response.UnprocessedKeys = new() { [table] = new KeysAndAttributes { Keys = [items.Keys[99]], ConsistentRead = items.ConsistentRead } };
                }

                return response;
            }, true);
            var names = Enumerable.Range(0, 100).Select(i => $"{i}").Append(Bad).Append("none").ToList();
            var response = await store.GetRDFTriplesAsync(new GetRDFTriplesRequest("t", [.. names.Concat(["0", Bad]).Select(Key)], true), default);
            Assert.AreEqual(string.Join(" ", names.SkipLast(2).Concat([Good, "-", "0", Good])), string.Join(" ", response.Items.Select(i => i?.Subject ?? "-")));
            AssertRequests(
                $"get t 100 from {From("0")} consistent True TOTAL",
                $"get t 2 from {From(Good)} consistent True TOTAL",
                $"get t 1 from {From("99")} consistent True TOTAL");
            AssertCapacity(6, 60, 600);
            Assert.AreEqual(new RDFTripleStoreConsumedCapacity(6, 60, 600), response.ConsumedCapacity);

            Assert.IsTrue((await store.GetRDFTriplesAsync(new GetRDFTriplesRequest("t", [], true), default)).Items.IsEmpty);
            AssertRequests();
        }

        [TestMethod]
        public async Task ItemsAreDeletedInBatchesOfTwentyFive()
        {
            static WriteRDFTriple Delete(string table, string subject)
            {
                return WriteRDFTriple.Create(new DeleteRDFTriple(table, Key(subject), VersionDetailCondition.None));
            }

            var isBusy = true;
            var store = Store(request =>
            {
                var items = ((BatchWriteItemRequest)request).RequestItems;
                var response = new BatchWriteItemResponse { ConsumedCapacity = [Capacity(1)] };
                if (isBusy)
                {
                    isBusy = false;
                    response.UnprocessedItems = new() { ["t"] = [items["t"][3]] };
                }

                return response;
            }, true);
            var writes = Enumerable.Range(0, 24).Select(i => Delete("t", $"{i}")).Append(Delete("u", "x")).Append(Delete("t", Bad)).ToImmutableList();
            await store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", true, writes), default);
            AssertRequests(
                $"write t 24 from {From("0")} u 1 from {From("x")} TOTAL",
                $"write t 1 from {From(Good)} TOTAL",
                $"write t 1 from {From("3")} TOTAL");
            AssertCapacity(3, 30, 300);

            await store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", true, []), default);
            await store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", false, []), default);
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(
                () => store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", false, [Delete("t", Bad), Delete("t", Good)]), default));
            AssertRequests();
        }

        [TestMethod]
        [Timeout(60000)]
        public async Task ItGivesUpIfDynamoDBStaysBusy()
        {
            var store = Store(request => request is BatchGetItemRequest get
                ? new BatchGetItemResponse { Responses = [], UnprocessedKeys = get.RequestItems }
                : new BatchWriteItemResponse { UnprocessedItems = ((BatchWriteItemRequest)request).RequestItems });
            await Assert.ThrowsExceptionAsync<GraphlessDBThroughputExceededException>(() => store.GetRDFTriplesAsync(new GetRDFTriplesRequest("t", [Key("a")], true), default));
            Assert.AreEqual(8, _requests.Count);
            _requests.Clear();
            await Assert.ThrowsExceptionAsync<GraphlessDBThroughputExceededException>(() => store.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest("", true, [WriteRDFTriple.Create(new DeleteRDFTriple("t", Key("a"), VersionDetailCondition.None))]), default));
            Assert.AreEqual(8, _requests.Count);
        }

        [TestMethod]
        public async Task HouseKeepingLeavesTransactionsForFiveMinutes()
        {
            await Store(_ => new RunHouseKeepingResponse([])).RunHouseKeepingAsync(default);
            AssertRequests("housekeeping 100 00:05:00 00:05:00");
        }

        [TestMethod]
        [DataRow(null, null, Exists, "", "")]
        [DataRow(3, null, IsNodeVersion, Node + "," + Detail, ":NodeVersion=3")]
        [DataRow(null, 4, IsEdgesVersion, Edges + "," + Detail, ":AllEdgesVersion=4")]
        [DataRow(3, 4, IsVersion, Edges + "," + Node + "," + Detail, ":AllEdgesVersion=4,:NodeVersion=3")]
        public async Task WritesAreConditionalOnTheVersionsGiven(int? node, int? edges, string condition, string names, string values)
        {
            var given = new VersionDetailCondition(node, edges);
            var store = Store(_ => new TransactWriteItemsResponse { ConsumedCapacity = [Capacity(2)] }, true);
            await store.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest(
                    "token",
                    false,
                    [
                        WriteRDFTriple.Create(new AddRDFTriple("t", Item(Bad))),
                        WriteRDFTriple.Create(new UpdateRDFTriple("t", Item("b"), given)),
                        WriteRDFTriple.Create(new DeleteRDFTriple("t", Key("c"), given)),
                        WriteRDFTriple.Create(new CheckRDFTripleVersion("t", Key("d"), given)),
                        WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion("t", Key("e"), given)),
                        WriteRDFTriple.Create(new UpdateRDFTripleAllEdgesVersion("t", Key("f"), given, 7)),
                    ]),
                default);
            var setNames = node == null ? $"{Edges},{Detail}" : $"{Edges},{Node},{Detail}";
            string With(string value)
            {
                return string.Join(",", values.Split(',', StringSplitOptions.RemoveEmptyEntries).Append(value).OrderBy(v => v.Split('=')[0], StringComparer.Ordinal));
            }

            AssertRequests("write token TOTAL: " + string.Join(
                "; ",
                $"put t {Good}p if {IsNew} [] []",
                $"put t bp if {condition} [{names}] [{values}]",
                $"delete t {From("c")} if {condition} [{names}] [{values}]",
                $"check t {From("d")} if {condition} [{names}] [{values}]",
                $"SET #VersionDetail.#AllEdgesVersion = #VersionDetail.#AllEdgesVersion + :incrementValue in t {From("e")} if {condition} [{setNames}] [{With(":incrementValue=1")}]",
                $"SET #VersionDetail.#AllEdgesVersion = :AllEdgesVersion_new in t {From("f")} if {condition} [{setNames}] [{With(":AllEdgesVersion_new=7")}]"));
            AssertCapacity(2, 20, 200);
        }

        [TestMethod]
        public async Task Bug153EveryWriteThatWasRefusedIsLoggedWithItsVersion()
        {
            var given = new VersionDetailCondition(3, null);
            var writes = new[]
            {
                WriteRDFTriple.Create(new AddRDFTriple("t", Item("a"))),
                WriteRDFTriple.Create(new AddRDFTriple("t", Item("x"))),
                WriteRDFTriple.Create(new UpdateRDFTriple("t", Item("b"), given)),
                WriteRDFTriple.Create(new DeleteRDFTriple("t", Key("c"), given)),
                WriteRDFTriple.Create(new CheckRDFTripleVersion("t", Key("d"), given)),
                WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion("t", Key("e"), given)),
            };
            var codes = new[] { "Failed", "None", "Failed", "Failed", "Failed", "Conflict" };
            var store = Store(_ => new TransactionCanceledException("Cancelled") { CancellationReasons = [.. codes.Select(c => new CancellationReason { Code = c })] });
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", false, [.. writes]), default));
            Assert.AreEqual(5, _messages.Count);
            foreach (var (message, code, subject) in _messages.Zip(codes.Where(c => c != "None"), "abcde".Select(c => $"{c}")))
            {
                StringAssert.Contains(message, $"CancellationReasonCode={code} ", StringComparison.Ordinal);
                StringAssert.Contains(message, $"Subject:{subject} Predicate:p", StringComparison.Ordinal);
                StringAssert.Contains(message, $"ConditionExpression={(subject == "a" ? IsNew : IsNodeVersion)} ", StringComparison.Ordinal);
                Assert.AreEqual(subject != "a", message.Contains("#NodeVersion:NodeVersion", StringComparison.Ordinal));
                Assert.AreEqual(subject != "a", message.Contains(" :NodeVersion:3", StringComparison.Ordinal) || message.Contains("=:NodeVersion:3", StringComparison.Ordinal));
            }
        }

        [TestMethod]
        public async Task AWriteOfNothingIsAnError()
        {
            var store = Store(_ => new TransactWriteItemsResponse());
            await Assert.ThrowsExceptionAsync<NotSupportedException>(
                () => store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("", false, [new WriteRDFTriple(null, null, null, null, null, null)]), default));
            AssertRequests();
        }

        private sealed class Logger(List<string> messages) : ILogger<AmazonDynamoDBRDFTripleStore>
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
            {
                return null;
            }

            public bool IsEnabled(LogLevel logLevel)
            {
                return true;
            }

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                messages.Add(formatter(state, exception));
            }
        }
    }
}
