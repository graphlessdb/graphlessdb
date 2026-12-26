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
using System.Diagnostics;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// The exact requests that whole transactions make, in order. The specifications say which are enough, but a check of a
    /// recorded run only fails if the values it records are wrong, and not if a request asks for more, or less, than it should.
    /// </summary>
    [TestClass]
    public sealed class TransactionRequestTests
    {
        private readonly InMemoryTables _tables = new(ImmutableDictionary<string, string>.Empty
            .Add("items", "id").Add("transactions", TransactionAttributeName.TXID.Value).Add("images", ImageAttributeName.ImageId.Value));

        private readonly List<string> _log = [];

        private TransactionClient Client(int? batchSize = null, bool quick = true, TimeSpan? stale = null)
        {
            var client = new TransactionClient(_tables, stale, batchSize, quick)
            {
                BeforeRequest = r =>
                {
                    _log.Add(Show(r));
                    return Task.CompletedTask;
                }
            };
            return client;
        }

        private static string Text(AttributeValue v)
        {
            return v.S ?? (v.N?.Length > 15 ? "now" : v.N) ?? (v.B != null ? "bytes" : v.IsMSet ? $"{{{Row(v.M)}}}" : "?");
        }

        private static string Row(Dictionary<string, AttributeValue>? row)
        {
            return string.Join(",", (row ?? []).OrderBy(a => a.Key, StringComparer.Ordinal).Select(a => $"{a.Key}={Text(a.Value)}"));
        }

        // The expression with its names and values in place, so every one of them has to be there and be right
        private static string With(string? expression, Dictionary<string, string>? names, Dictionary<string, AttributeValue>? values)
        {
            return Regex.Replace(expression ?? "", "[#:][A-Za-z0-9_]+", m => m.Value[0] == '#' ? names?.GetValueOrDefault(m.Value) ?? m.Value : $"'{(values?.GetValueOrDefault(m.Value) is { } v ? Text(v) : m.Value)}'");
        }

        private static string Show(object request)
        {
            var text = request switch
            {
                GetItemRequest r => $"get {r.TableName} {Row(r.Key)} [{With(r.ProjectionExpression, r.ExpressionAttributeNames, null)}] {(r.ConsistentRead ? "consistent" : "eventual")}",
                PutItemRequest r => $"put {r.TableName} {Row(r.Item)} if {With(r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} {r.ReturnValuesOnConditionCheckFailure}",
                UpdateItemRequest r => $"update {r.TableName} {Row(r.Key)} {With(r.UpdateExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} if {With(r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} {r.ReturnValues} {r.ReturnValuesOnConditionCheckFailure}",
                DeleteItemRequest r => $"delete {r.TableName} {Row(r.Key)}",
                ScanRequest r => $"scan {r.TableName}",
                DescribeTableRequest r => $"describe {r.TableName}",
                TransactGetItemsRequest r => $"read {(r.TransactItems[0].Get.ProjectionExpression == null ? string.Join("; ", r.TransactItems.Select(Show)) : InAnyOrder(r.TransactItems.Select(Show)))}",
                TransactWriteItemsRequest r when r.TransactItems.All(i => (i.Delete?.ConditionExpression ?? i.Update?.ConditionExpression ?? i.Put?.ConditionExpression)?.Contains("_expected", StringComparison.Ordinal) == true) => $"release {InAnyOrder(r.TransactItems.Select(Show))}",
                TransactWriteItemsRequest r => $"write {string.Join("; ", r.TransactItems.Select(Show))}",
                _ => throw new NotSupportedException(),
            };
            return Text(text);
        }

        private static string Text(string text)
        {
            text = Regex.Replace(text, "[0-9a-f]{8}-[0-9a-f-]{27}", "tx");
            text = Regex.Replace(text, "attribute_(not_)?exists\\(([A-Za-z_]+)\\)", m => (m.Groups[1].Success ? "no " : "has ") + m.Groups[2].Value);
            text = Regex.Replace(text, "=\\[{.*}\\]", m => $"=[{string.Join(",", Regex.Matches(m.Value, "\"(id|v)\":{\"S\":\"([a-z]+)\"").Select(v => v.Groups[2].Value).Distinct().Order(StringComparer.Ordinal))}]");
            text = Regex.Replace(text, "(_Tx[A-Za-z]+, ){3}_Tx[A-Za-z]+", "the lock");
            return Regex.Replace(text, " +$", "");
        }

        // Locks are released in no particular order
        private static string InAnyOrder(IEnumerable<string> items)
        {
            return string.Join("; ", items.Order(StringComparer.Ordinal));
        }

        private static string Show(TransactGetItem i)
        {
            return $"{i.Get.TableName} {Row(i.Get.Key)} [{With(i.Get.ProjectionExpression, i.Get.ExpressionAttributeNames, null)}]";
        }

        private static string Show(TransactWriteItem item)
        {
            return item switch
            {
                { Put: { } r } => $"put {r.TableName} {Row(r.Item)} if {With(r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} {r.ReturnValuesOnConditionCheckFailure}",
                { Update: { } r } => $"update {r.TableName} {Row(r.Key)} {With(r.UpdateExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} if {With(r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} {r.ReturnValuesOnConditionCheckFailure}",
                { Delete: { } r } => $"delete {r.TableName} {Row(r.Key)} if {With(r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} {r.ReturnValuesOnConditionCheckFailure}",
                { ConditionCheck: { } r } => $"check {r.TableName} {Row(r.Key)} if {With(r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)} {r.ReturnValuesOnConditionCheckFailure}",
                _ => throw new NotSupportedException(),
            };
        }

        private void Set(string id, params (string Name, string Value)[] attributes)
        {
            var row = new Dictionary<string, AttributeValue> { ["id"] = new(id) };
            foreach (var (name, value) in attributes)
            {
                row[name] = name == ItemAttributeName.DATE.Value ? new() { N = value } : new(value);
            }

            _tables.Write([new RowWrite("items", new() { ["id"] = new(id) }, _ => true, _ => row)]);
        }

        private static Dictionary<string, AttributeValue> Key(string id)
        {
            return new() { ["id"] = new(id) };
        }

        private static TransactWriteItem Update(string id, string? condition = null)
        {
            return new()
            {
                Update = new() { TableName = "items", Key = Key(id), UpdateExpression = "SET v = :v", ConditionExpression = condition, ExpressionAttributeValues = new() { [":v"] = new("new") } }
            };
        }

        private void AssertLog(string expected)
        {
            Assert.AreEqual(expected.Trim().ReplaceLineEndings("\n"), string.Join("\n", _log));
            _log.Clear();
        }

        private static TransactWriteItemsRequest Write(params TransactWriteItem[] items)
        {
            return new() { TransactItems = [.. items] };
        }

        private static TransactGetItemsRequest Read(params string[] ids)
        {
            return new() { TransactItems = [.. ids.Select(i => new TransactGetItem { Get = new Get { TableName = "items", Key = Key(i) } })] };
        }

        private static TransactWriteItem Put(string id, string? condition = null)
        {
            return new()
            {
                Put = new() { TableName = "items", Item = new() { ["id"] = new(id), ["v"] = new("new") }, ConditionExpression = condition }
            };
        }

        private static TransactWriteItem Delete(string id, string? condition = null)
        {
            return new()
            {
                Delete = new() { TableName = "items", Key = Key(id), ConditionExpression = condition }
            };
        }

        private static TransactWriteItem Check(string id, string condition)
        {
            return new()
            {
                ConditionCheck = new() { TableName = "items", Key = Key(id), ConditionExpression = condition }
            };
        }

        private static UpdateItemRequest UpdateOne(string id)
        {
            return new()
            {
                TableName = "items",
                Key = Key(id),
                UpdateExpression = "SET v = :v",
                ExpressionAttributeValues = new() { [":v"] = new("new") }
            };
        }

        private static GetItemRequest Get(string id)
        {
            return new() { TableName = "items", Key = Key(id) };
        }

        private string V(string id)
        {
            return _tables.Read("items", Key(id)).GetValueOrDefault("v")?.S ?? "-";
        }

        private static string Reasons(TransactionCanceledException ex)
        {
            return string.Join(" ", ex.CancellationReasons.Select(r => r.Code == "None" ? "-" : r.Item?.Count > 0 ? $"{r.Code}:{Row(r.Item)}" : r.Code));
        }

        private int Count(string start)
        {
            var count = _log.Count(l => l.StartsWith(start, StringComparison.Ordinal));
            _log.Clear();
            return count;
        }

        // Replaces the requests chosen by a failure
        private static void Fail(TransactionClient client, Func<object, bool> isFailed, Func<Exception> error)
        {
            var log = client.BeforeRequest;
            client.BeforeRequest = async r =>
            {
                await log(r);
                if (isFailed(r))
                {
                    throw error();
                }
            };
        }

        private static bool IsUpdateOf(object request, string table)
        {
            return request is UpdateItemRequest update && update.TableName == table;
        }

        [TestInitialize]
        public void AddItems()
        {
            Set("a", ("v", "old"));
            Set("b", ("v", "old"));
            Set("d", ("v", "old"));
        }

        [TestMethod]
        public async Task EveryKindOfRequestInATransaction()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.TransactWriteItemsAsync(id, Write(Update("a"), Put("c"), Delete("b"), Check("d", "attribute_exists(v)")), default);
            Assert.AreEqual("new", (await client.Db.GetItemAsync(id, Get("a"), default)).Item["v"].S);
            await client.Db.CommitTransactionAsync(id, default);
            AssertLog("""
                put transactions _TxD=now,_TxF=0,_TxId=tx,_TxS=P,_TxV=1 if no _TxId
                describe items
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=c if no id ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=d SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=a []; items id=c []; items id=b []
                write put images _TxI=tx_2,_TxIV=[a,b,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                write update items id=a SET _TxA = '1', v = 'new' if _TxId = 'tx' AND no _TxA ALL_OLD; put items _TxA=1,_TxD=now,_TxId=tx,_TxT=1,id=c,v=new if _TxId = 'tx' AND no _TxA ALL_OLD; check items id=d if (_TxId = 'tx' AND no _TxA) AND (has v) ALL_OLD
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '3', _TxD = 'now' if _TxS = 'P' AND _TxV = '2' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND has _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                get images _TxI=tx_3 [] consistent
                get transactions _TxId=tx [] consistent
                get items id=a [] consistent
                update transactions _TxId=tx SET _TxV = '4', _TxS = 'C', _TxD = 'now', _TxF = '0' if _TxV = '3' NONE
                read items id=a [id, the lock]; items id=b [id, the lock]; items id=c [id, the lock]; items id=d [id, the lock]
                release delete items id=b if _TxId = 'tx' ; update items id=a REMOVE the lock if _TxId = 'tx' ; update items id=c REMOVE the lock if _TxId = 'tx' ; update items id=d REMOVE the lock if _TxId = 'tx'
                delete images _TxI=tx_2
                delete images _TxI=tx_3
                update transactions _TxId=tx SET _TxV = '5', _TxS = 'C', _TxD = 'now', _TxF = '1' if _TxV = '4' NONE
                """);

            await client.Db.CommitTransactionAsync(id, default);
            AssertLog("");
            using var other = Client();
            await other.Db.CommitTransactionAsync(id, default);
            AssertLog("""
                get transactions _TxId=tx [] consistent
                """);
        }

        [TestMethod]
        public async Task RollingBack()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            await client.Db.PutItemAsync(id, new PutItemRequest { TableName = "items", Item = Key("c") }, default);
            await client.Db.DeleteItemAsync(id, new DeleteItemRequest { TableName = "items", Key = Key("b"), ConditionExpression = "attribute_exists(v)" }, default);
            _log.RemoveAll(l => !l.Contains(" items", StringComparison.Ordinal));
            AssertLog("""
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=a []
                update items id=a SET _TxA = '1', v = 'new' if _TxId = 'tx' AND no _TxA  ALL_OLD
                describe items
                write put items _TxD=now,_TxId=tx,_TxT=1,id=c if no id ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=c []
                put items _TxA=1,_TxD=now,_TxId=tx,_TxT=1,id=c if _TxId = 'tx' AND no _TxA ALL_OLD
                write update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=b []
                write check items id=b if (_TxId = 'tx' AND no _TxA) AND (has v) ALL_OLD
                """);
            await client.Db.RollbackTransactionAsync(id, default);
            AssertLog("""
                update transactions _TxId=tx SET _TxV = '5', _TxS = 'R', _TxD = 'now', _TxF = '0' if _TxV = '4' NONE
                get images _TxI=tx_2 [] consistent
                get images _TxI=tx_3 [] consistent
                get images _TxI=tx_4 [] consistent
                read items id=a [id, the lock]; items id=b [id, the lock]; items id=c [id, the lock]
                release delete items id=c if _TxId = 'tx' AND has _TxT ; put items id=a,v=old if _TxId = 'tx' ; update items id=b REMOVE the lock if _TxId = 'tx' AND no _TxA
                delete images _TxI=tx_2
                delete images _TxI=tx_3
                delete images _TxI=tx_4
                update transactions _TxId=tx SET _TxV = '6', _TxS = 'R', _TxD = 'now', _TxF = '1' if _TxV = '5' NONE
                """);
        }

        [TestMethod]
        public async Task AQuickWriteChecksThatNothingIsLocked()
        {
            using var client = Client();
            await client.Db.TransactWriteItemsAsync(Write(Update("a", "v = :v OR attribute_exists(v)"), Put("c", "attribute_not_exists(v)"), Delete("b", "attribute_exists(v)"), Check("d", "attribute_exists(v)")), default);
            await client.Db.TransactWriteItemsAsync(Write(Update("a"), Put("c"), Delete("b")), default);
            AssertLog("""
                write update items id=a SET v = 'new' if (v = 'new' OR has v) AND no _TxId AND no _TxA AND no _TxT ALL_OLD; put items id=c,v=new if (no v) AND no _TxId AND no _TxA AND no _TxT ALL_OLD; delete items id=b if (has v) AND no _TxId AND no _TxA AND no _TxT ALL_OLD; check items id=d if (has v) AND no _TxId AND no _TxA AND no _TxT ALL_OLD
                write update items id=a SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD; put items id=c,v=new if no _TxId AND no _TxA AND no _TxT ALL_OLD; delete items id=b if no _TxId AND no _TxA AND no _TxT ALL_OLD
                """);
        }

        [TestMethod]
        public async Task ALockWithNoTransactionIsRemoved()
        {
            Set("a", ("v", "old"), (ItemAttributeName.TXID.Value, "gone"), (ItemAttributeName.DATE.Value, "5"));
            Set("b", (ItemAttributeName.TXID.Value, "gone"), (ItemAttributeName.DATE.Value, "5"), (ItemAttributeName.TRANSIENT.Value, "1"));
            using var client = Client();
            await client.Db.TransactWriteItemsAsync(Write(Update("a"), Update("b"), Update("d")), default);
            AssertLog("""
                write update items id=a SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD; update items id=b SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD; update items id=d SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD
                get transactions _TxId=gone [] consistent
                release delete items id=b if _TxId = 'gone' AND has _TxT ; update items id=a REMOVE the lock if _TxId = 'gone' AND no _TxA
                write update items id=a SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD; update items id=b SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD; update items id=d SET v = 'new' if no _TxId AND no _TxA AND no _TxT ALL_OLD
                """);
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task ALockIsOnlyTakenFromATransactionThatIsStale(bool isStale)
        {
            using var other = Client();
            var id = await other.Db.BeginTransactionAsync(default);
            await other.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            using var client = Client(null, true, isStale ? TimeSpan.Zero : TimeSpan.FromHours(1));
            _log.Clear();
            var write = client.Db.TransactWriteItemsAsync(Write(Put("a")), default);
            if (isStale)
            {
                await write;
            }
            else
            {
                await Assert.ThrowsExceptionAsync<TransactionConflictedException>(() => write);
            }

            AssertLog(isStale ? """
                write put items id=a,v=new if no _TxId AND no _TxA AND no _TxT ALL_OLD
                describe items
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx SET _TxV = '3', _TxS = 'R', _TxD = 'now', _TxF = '0' if _TxV = '2' NONE
                get images _TxI=tx_2 [] consistent
                read items id=a [id, the lock]
                release put items id=a,v=old if _TxId = 'tx'
                delete images _TxI=tx_2
                update transactions _TxId=tx SET _TxV = '4', _TxS = 'R', _TxD = 'now', _TxF = '1' if _TxV = '3' NONE
                write put items id=a,v=new if no _TxId AND no _TxA AND no _TxT ALL_OLD
                """ : """
                write put items id=a,v=new if no _TxId AND no _TxA AND no _TxT ALL_OLD
                describe items
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                write put items id=a,v=new if no _TxId AND no _TxA AND no _TxT ALL_OLD
                """);
        }

        [TestMethod]
        public async Task LargeRequestsGiveTheirResultsInTheOrderOfTheRequest()
        {
            using var client = Client(2);
            await client.Db.TransactWriteItemsAsync(Write(Update("d"), Update("b"), Put("c")), default);
            Assert.AreEqual("- new new new", $"{V("x")} {V("b")} {V("c")} {V("d")}");
            _log.RemoveAll(l => !l.StartsWith("write", StringComparison.Ordinal));
            AssertLog("""
                write update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write put items _TxD=now,_TxId=tx,_TxT=1,id=c if no id ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write put images _TxI=tx_2,_TxIV=[b,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                write update items id=b SET _TxA = '1', v = 'new' if _TxId = 'tx' AND no _TxA ALL_OLD; put items _TxA=1,_TxD=now,_TxId=tx,_TxT=1,id=c,v=new if _TxId = 'tx' AND no _TxA ALL_OLD
                write update items id=d SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write put images _TxI=tx_3,_TxIV=[d,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                write update items id=d SET _TxA = '1', v = 'new' if _TxId = 'tx' AND no _TxA ALL_OLD
                """);

            var failed = Update("d", "v = :v AND attribute_not_exists(v)");
            var failedItem = Update("c", "attribute_not_exists(v)");
            failedItem.Update.ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD;
            Assert.AreEqual(
                "- - ConditionalCheckFailed:id=c,v=new",
                Reasons(await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.TransactWriteItemsAsync(Write(failed, Update("b"), failedItem), default))));
            Assert.AreEqual(
                "ConditionalCheckFailed - -",
                Reasons(await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.TransactWriteItemsAsync(Write(failed, Update("b"), Update("a")), default))));
            Assert.AreEqual("old new", $"{V("a")} {V("b")}");

            var read = await client.Db.TransactGetItemsAsync(
                Read("d", "x", "a"), default);
            Assert.AreEqual("d - a", string.Join(" ", read.Responses.Select(r => r.Item.GetValueOrDefault("id")?.S ?? "-")));
        }

        [TestMethod]
        public async Task ALargeReadSaysWhichItemWasRefused()
        {
            using var client = Client(2);
            Fail(
                client,
                r => r is TransactGetItemsRequest get && get.TransactItems.Any(i => i.Get.Key["id"].S == "d"),
                () => new TransactionCanceledException("Refused") { CancellationReasons = [new() { Code = "Mine" }] });
            var ex = await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.TransactGetItemsAsync(
                Read("d", "b", "a"), default));
            Assert.AreEqual("Mine - -", Reasons(ex));
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task ALargeRequestSucceedsIfOnlyTheAnswerToItsCommitWasLost(bool isRead)
        {
            using var client = Client(2);
            client.AfterRequest = (r, _) =>
            {
                if (IsUpdateOf(r, "transactions") && Show(r).Contains("_TxS = 'C'", StringComparison.Ordinal))
                {
                    client.AfterRequest = (_, _) => { };
                    throw new InvalidOperationException("Lost");
                }
            };
            if (isRead)
            {
                var read = await client.Db.TransactGetItemsAsync(
                    Read("a"), default);
                Assert.AreEqual("old", read.Responses.Single().Item["v"].S);
            }
            else
            {
                await client.Db.TransactWriteItemsAsync(Write(Update("a"), Update("b"), Update("d")), default);
                Assert.AreEqual("new", V("a"));
            }
        }

        [TestMethod]
        public async Task ItTriesThreeTimesMoreToChangeATransaction()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            _log.Clear();
            var log = client.BeforeRequest;
            Fail(client, r => IsUpdateOf(r, "transactions"), () => new ConditionalCheckFailedException("Changed"));
            await Assert.ThrowsExceptionAsync<TransactionException>(() => client.Db.CommitTransactionAsync(id, default));
            AssertLog("""
                update transactions _TxId=tx SET _TxV = '2', _TxS = 'C', _TxD = 'now', _TxF = '0' if _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx SET _TxV = '2', _TxS = 'C', _TxD = 'now', _TxF = '0' if _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx SET _TxV = '2', _TxS = 'C', _TxD = 'now', _TxF = '0' if _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx SET _TxV = '2', _TxS = 'C', _TxD = 'now', _TxF = '0' if _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                """);
            await Assert.ThrowsExceptionAsync<TransactionException>(() => client.Db.UpdateItemAsync(id, UpdateOne("a"), default));
            AssertLog("""
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                """);

            // Anything else may have worked, so it is for the caller to ask again
            client.BeforeRequest = log;
            Fail(client, r => IsUpdateOf(r, "transactions"), () => new InvalidOperationException("Lost"));
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.Db.CommitTransactionAsync(id, default));
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.Db.UpdateItemAsync(id, UpdateOne("a"), default));
            Assert.AreEqual(2, Count("update transactions"));
        }

        [TestMethod]
        public async Task ItTriesThreeTimesMoreToApplyARequest()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            var log = client.BeforeRequest;

            // Refused as if the transaction had finished, although it has not
            Fail(
                client,
                r => r is TransactWriteItemsRequest write && write.TransactItems[^1].ConditionCheck?.TableName == "transactions",
                () => new TransactionCanceledException("Refused") { CancellationReasons = [new() { Code = "None" }, new() { Code = "ConditionalCheckFailed" }] });
            _log.Clear();
            await Assert.ThrowsExceptionAsync<TransactionException>(() => client.Db.UpdateItemAsync(id, UpdateOne("a"), default));
            AssertLog("""
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                get transactions _TxId=tx [] consistent
                """);
            client.BeforeRequest = log;
            Fail(client, r => IsUpdateOf(r, "items"), () => new InvalidOperationException("Lost"));
            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => client.Db.UpdateItemAsync(id, UpdateOne("a"), default));
            Assert.AreEqual(1, Count("update items"));
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task ATransactionThatFinishesBeforeARequestIsAppliedIsTidiedUp(bool commits)
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(id, UpdateOne("b"), default);
            var isDone = false;
            client.BeforeRequest = r =>
            {
                _log.Add(Show(r));
                if (!isDone && r is GetItemRequest get && get.TableName == "transactions")
                {
                    // It only gets as far as deciding
                    isDone = true;
                    var transaction = _tables.Read("transactions", get.Key);
                    transaction["_TxS"] = new(commits ? "C" : "R");
                    _tables.Write([new RowWrite("transactions", get.Key, _ => true, _ => transaction)]);
                }

                return Task.CompletedTask;
            };
            _log.Clear();
            Task Action()
            {
                return client.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            }

            if (commits)
            {
                await Assert.ThrowsExceptionAsync<TransactionCommittedException>(Action);
            }
            else
            {
                await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(Action);
            }

            AssertLog(commits ? """
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '3', _TxD = 'now' if _TxS = 'P' AND _TxV = '2' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=a []
                write put images _TxI=tx_3,_TxIV=[a,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                read items id=a [id, the lock]; items id=b [id, the lock]
                release update items id=a REMOVE the lock if _TxId = 'tx' ; update items id=b REMOVE the lock if _TxId = 'tx'
                delete images _TxI=tx_2
                delete images _TxI=tx_3
                update transactions _TxId=tx SET _TxV = '4', _TxS = 'C', _TxD = 'now', _TxF = '1' if _TxV = '3' NONE
                """ : """
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '3', _TxD = 'now' if _TxS = 'P' AND _TxV = '2' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=a []
                write put images _TxI=tx_3,_TxIV=[a,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                get images _TxI=tx_2 [] consistent
                get images _TxI=tx_3 [] consistent
                read items id=a [id, the lock]; items id=b [id, the lock]
                release put items id=b,v=old if _TxId = 'tx' ; update items id=a REMOVE the lock if _TxId = 'tx' AND no _TxA
                delete images _TxI=tx_2
                delete images _TxI=tx_3
                update transactions _TxId=tx SET _TxV = '4', _TxS = 'R', _TxD = 'now', _TxF = '1' if _TxV = '3' NONE
                get images _TxI=tx_3 [] consistent
                release update items id=a REMOVE the lock if _TxId = 'tx' AND no _TxA
                """);
        }

        [TestMethod]
        public async Task HousekeepingLeavesWhatIsNew()
        {
            using var client = Client();
            var active = await client.Db.BeginTransactionAsync(default);
            var done = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(done, UpdateOne("a"), default);
            await client.Db.CommitTransactionAsync(done, default);
            async Task<string> KeepAsync(TimeSpan delete, TimeSpan rollback)
            {
                using var other = Client();
                var response = await other.Db.RunHouseKeepingAsync(new RunHouseKeepingRequest(10, delete, rollback), default);
                return string.Join(" ", response.Items.Select(i => $"{(i.Transaction.Id == active.Id ? "active" : "done")}:{i.Action}").Order(StringComparer.Ordinal));
            }

            var hour = TimeSpan.FromHours(1);
            Assert.AreEqual("", await KeepAsync(hour, hour));
            Assert.AreEqual("done:Removed", await KeepAsync(TimeSpan.Zero, hour));
            _log.Clear();
            Assert.AreEqual("active:RolledBack", await KeepAsync(hour, TimeSpan.Zero));
            AssertLog("""
                scan transactions
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx SET _TxV = '2', _TxS = 'R', _TxD = 'now', _TxF = '0' if _TxV = '1' NONE
                update transactions _TxId=tx SET _TxV = '3', _TxS = 'R', _TxD = 'now', _TxF = '1' if _TxV = '2' NONE
                """);
        }

        [TestMethod]
        public async Task ACommitThatIsToldToGoOnTidiesUp()
        {
            using var client = Client();
            client.Events.OnDoCommitBeginAsync = (_, _) => Task.FromResult(false);
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            await client.Db.CommitTransactionAsync(id, default);
            Assert.AreEqual("id=a,v=new", Row(_tables.Read("items", Key("a"))));
        }

        private static TransactionCanceledException Cancelled(params string[] codes)
        {
            return new("Cancelled") { CancellationReasons = [.. codes.Select(c => new CancellationReason { Code = c })] };
        }

        [TestMethod]
        public async Task AnEmptyTransactionNeedsNoItems()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.CommitTransactionAsync(id, default);
            AssertLog("""
                put transactions _TxD=now,_TxF=0,_TxId=tx,_TxS=P,_TxV=1 if no _TxId
                update transactions _TxId=tx SET _TxV = '2', _TxS = 'C', _TxD = 'now', _TxF = '0' if _TxV = '1' NONE
                update transactions _TxId=tx SET _TxV = '3', _TxS = 'C', _TxD = 'now', _TxF = '1' if _TxV = '2' NONE
                """);
        }

        [TestMethod]
        public async Task ADeleteIsOnlyAppliedWhenItIsReleased()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            _log.Clear();
            await client.Db.TransactWriteItemsAsync(id, Write(Delete("a")), default);
            await client.Db.DeleteItemAsync(id, new DeleteItemRequest { TableName = "items", Key = Key("b") }, default);
            AssertLog("""
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=a []
                write put images _TxI=tx_2,_TxIV=[a,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '3', _TxD = 'now' if _TxS = 'P' AND _TxV = '2' NONE
                write update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=b []
                write put images _TxI=tx_3,_TxIV=[b,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                get transactions _TxId=tx [] consistent
                """);
        }

        [TestMethod]
        public async Task WhetherAnItemExistsIsGuessedFromTheRequest()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            _log.Clear();
            await client.Db.TransactWriteItemsAsync(
                id, Write(Put("a", "attribute_exists(v)"), Put("x", "attribute_not_exists(v)"), Update("b"), Update("d", "attribute_exists(v)"), Check("y", "attribute_not_exists(v)"), Delete("z")), default);
            _log.RemoveRange(4, _log.Count - 4);
            AssertLog("""
                describe items
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '2', _TxD = 'now' if _TxS = 'P' AND _TxV = '1' NONE
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=x if no id ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=d SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=y SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=z SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=x if no id ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=d SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=y if no id ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=z if no id ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                """);
        }

        [TestMethod]
        public async Task ARequestThatWasAlreadyAppliedIsOnlyChecked()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            var isLost = false;
            client.AfterRequest = (r, ex) =>
            {
                if (!isLost && ex == null && Show(r).Contains("SET _TxA = '1'", StringComparison.Ordinal))
                {
                    isLost = true;
                    throw new TransactionException(id.Id, "Lost");
                }
            };
            _log.Clear();
            await client.Db.TransactWriteItemsAsync(id, Write(Update("a"), Put("c"), Delete("b", "attribute_exists(v)"), Check("d", "attribute_exists(v)")), default);
            Assert.IsTrue(isLost);
            _log.RemoveRange(0, _log.FindIndex(l => l.Contains("SET _TxA = '1'", StringComparison.Ordinal)) + 1);
            AssertLog("""
                get transactions _TxId=tx [] consistent
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=c if no id ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=d SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND has _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=c SET _TxId = 'tx', _TxD = 'now' if (has id) AND has _TxA AND has _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=d SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=a []; items id=c []; items id=b []
                write put images _TxI=tx_2,_TxIV=[b,old] if no _TxI ; check transactions _TxId=tx if _TxS = 'P'
                get images _TxI=tx_2 [] consistent
                get transactions _TxId=tx [] consistent
                write check items id=a if _TxId = 'tx' AND has _TxA ALL_OLD; check items id=c if _TxId = 'tx' AND has _TxA ALL_OLD; check items id=b if (_TxId = 'tx' AND no _TxA) AND (has v) ALL_OLD; check items id=d if (_TxId = 'tx' AND no _TxA) AND (has v) ALL_OLD
                """);

            isLost = false;
            var update = UpdateOne("e");
            update.ReturnValues = "ALL_NEW";
            Set("e", ("v", "old"));
            Assert.AreEqual("id=e,v=new", Row((await client.Db.UpdateItemAsync(id, update, default)).Attributes));
            Assert.IsTrue(isLost);
            _log.RemoveRange(0, _log.FindIndex(l => l.Contains("SET _TxA = '1'", StringComparison.Ordinal)) + 1);
            AssertLog("""
                get transactions _TxId=tx [] consistent
                write update items id=e SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write update items id=e SET _TxId = 'tx', _TxD = 'now' if (has id) AND has _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                read items id=e []
                get images _TxI=tx_3 [] consistent
                get transactions _TxId=tx [] consistent
                get items id=e [] consistent
                """);
        }

        [TestMethod]
        public async Task ReasonsAreInTheOrderOfTheRequest()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);

            // One is not backed up, and one is not there to be read
            Fail(client, r => r is TransactGetItemsRequest, () => Cancelled("Mine"));
            Assert.AreEqual("- Mine", Reasons(await Assert.ThrowsExceptionAsync<TransactionCanceledException>(
                () => client.Db.TransactWriteItemsAsync(id, Write(Check("d", "attribute_exists(v)"), Update("a")), default))));
            await client.Db.RollbackTransactionAsync(id, default);
        }

        [TestMethod]
        public async Task WhatIsNotThereIsNotRead()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            _log.Clear();
            var read = await client.Db.TransactGetItemsAsync(id, Read("x", "a", "y", "b"), default);
            Assert.AreEqual("|id=a,v=new||id=b,v=old", string.Join("|", read.Responses.Select(r => Row(r.Item))));
            AssertLog("""
                update transactions _TxId=tx ADD _TxR '?' SET _TxV = '3', _TxD = 'now' if _TxS = 'P' AND _TxV = '2' NONE
                write update items id=x SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=y SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                write put items _TxD=now,_TxId=tx,_TxT=1,id=x if no id ALL_OLD; update items id=a SET _TxId = 'tx', _TxD = 'now' if (has id) AND has _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; put items _TxD=now,_TxId=tx,_TxT=1,id=y if no id ALL_OLD; update items id=b SET _TxId = 'tx', _TxD = 'now' if (has id) AND no _TxA AND no _TxT AND (no _TxId OR _TxId = 'tx') ALL_OLD; check transactions _TxId=tx if _TxS = 'P'
                get images _TxI=tx_3 [] consistent
                get transactions _TxId=tx [] consistent
                read items id=a []; items id=b []
                """);
            read = await client.Db.TransactGetItemsAsync(id, Read("x"), default);
            Assert.AreEqual(0, read.Responses.Single().Item.Count);
            Assert.AreEqual(0, _log.Count(l => l.StartsWith("read", StringComparison.Ordinal)));
            Fail(client, r => r is TransactGetItemsRequest, () => Cancelled("Mine"));
            Assert.AreEqual(
                "- Mine",
                Reasons(await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.TransactGetItemsAsync(id, Read("x", "a"), default))));
        }

        [TestMethod]
        public async Task ADeleteThatDynamoDBWasTooBusyForIsNotRefused()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            var request = new DeleteItemRequest { TableName = "items", Key = Key("a"), ConditionExpression = "attribute_exists(v)" };
            var log = client.BeforeRequest;
            Fail(client, r => r is TransactWriteItemsRequest write && write.TransactItems[0].ConditionCheck != null, () => Cancelled("TransactionConflict"));
            Assert.AreEqual(
                "TransactionConflict",
                Reasons(await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.DeleteItemAsync(id, request, default))));
            client.BeforeRequest = log;
            Fail(client, r => r is TransactWriteItemsRequest write && write.TransactItems[0].ConditionCheck != null, () => new TransactionCanceledException("No reasons"));
            await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => client.Db.DeleteItemAsync(id, request, default));
        }

        [TestMethod]
        [DataRow("ConditionalCheckFailed", 5)]
        [DataRow("TransactionConflict", 5)]
        [DataRow("ValidationError", 1)]
        public async Task LocksAreReleasedAgainIfTheItemsChangeOrAreBusy(string code, int expected)
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            var log = client.BeforeRequest;
            Fail(client, r => Show(r).StartsWith("release", StringComparison.Ordinal), () => Cancelled("None", code));
            _log.Clear();

            // It committed, and what is left can be done later
            var watch = Stopwatch.StartNew();
            await client.Db.CommitTransactionAsync(id, default);
            Assert.IsTrue(code != "TransactionConflict" || watch.ElapsedMilliseconds >= 60, $"Only waited for {watch.ElapsedMilliseconds} ms");
            Assert.AreEqual($"{expected} {expected}", $"{_log.Count(l => l.StartsWith("read", StringComparison.Ordinal))} {_log.Count(l => l.StartsWith("release", StringComparison.Ordinal))}");
            Assert.AreEqual(0, _log.Count(l => l.StartsWith("delete", StringComparison.Ordinal)));
            client.BeforeRequest = log;
            await client.Db.CommitTransactionAsync(id, default);
            Assert.AreEqual("id=a,v=new", Row(_tables.Read("items", Key("a"))));
        }

        [TestMethod]
        [DataRow("C")]
        [DataRow("R")]
        public async Task ATransactionThatFinishesWhileItsItemsAreBeingLockedSaysSo(string state)
        {
            foreach (var attempt in new[] { 1, 2 })
            {
                using var client = Client();
                var id = await client.Db.BeginTransactionAsync(default);
                var attempts = 0;
                client.BeforeRequest = r =>
                {
                    if (r is TransactWriteItemsRequest write && write.TransactItems[^1].ConditionCheck?.TableName == "transactions" && ++attempts == attempt)
                    {
                        var transaction = _tables.Read("transactions", write.TransactItems[^1].ConditionCheck.Key);
                        transaction["_TxS"] = new(state);
                        transaction["_TxF"] = new("1");
                        _tables.Write([new RowWrite("transactions", write.TransactItems[^1].ConditionCheck.Key, _ => true, _ => transaction)]);
                    }

                    return Task.CompletedTask;
                };

                // The guess that it is there is wrong, so there are two
                Task Action()
                {
                    return client.Db.UpdateItemAsync(id, UpdateOne("x"), default);
                }

                if (state == "C")
                {
                    Assert.IsInstanceOfType<TransactionCanceledException>((await Assert.ThrowsExceptionAsync<TransactionCommittedException>(Action)).InnerException);
                }
                else
                {
                    Assert.IsInstanceOfType<TransactionCanceledException>((await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(Action)).InnerException);
                }

                Assert.AreEqual(attempt, attempts);
                Assert.AreEqual(0, _tables.Read("items", Key("x")).Count);
            }
        }

        [TestMethod]
        public async Task AnItemCannotBeRestoredWithoutItsBackup()
        {
            using var client = Client();
            var id = await client.Db.BeginTransactionAsync(default);
            await client.Db.UpdateItemAsync(id, UpdateOne("a"), default);
            var transaction = await client.GetAsync(id, default);
            await Assert.ThrowsExceptionAsync<NotSupportedException>(() => client.Part<IVersionedItemStore>().ReleaseLocksAsync(
                transaction, true, [], default));
        }

        [TestMethod]
        public async Task EveryPartOfAKeyHasToBeThere()
        {
            var locks = new List<string>();
            var database = Fake.Of<IAmazonDynamoDB>((_, args) =>
            {
                switch (args[0])
                {
                    case DescribeTableRequest:
                        return Task.FromResult(new DescribeTableResponse { Table = new() { KeySchema = [new("id", KeyType.HASH), new("sort", KeyType.RANGE)] } });
                    case PutItemRequest:
                        return Task.FromResult(new PutItemResponse());
                    case UpdateItemRequest:
                        return Task.FromResult(new UpdateItemResponse());
                    case TransactWriteItemsRequest write:
                        locks.Add(Show(write.TransactItems[0]));
                        return Task.FromException<TransactWriteItemsResponse>(new NotSupportedException());
                    default:
                        throw new NotSupportedException();
                }
            });
            using var client = new TransactionClient(database, "");
            var id = await client.Db.BeginTransactionAsync(default);
            static Dictionary<string, AttributeValue> Both()
            {
                return new() { ["id"] = new("a"), ["sort"] = new("b") };
            }

            await Assert.ThrowsExceptionAsync<NotSupportedException>(() => client.Db.PutItemAsync(id, new PutItemRequest { TableName = "items", Item = Both() }, default));
            id = await client.Db.BeginTransactionAsync(default);
            await Assert.ThrowsExceptionAsync<NotSupportedException>(() => client.Db.UpdateItemAsync(id, new UpdateItemRequest { TableName = "items", Key = Both(), UpdateExpression = "REMOVE v" }, default));
            StringAssert.Matches(Text(locks[0]), new Regex("if no (id AND no sort|sort AND no id)"));
            StringAssert.Matches(Text(locks[1]), new Regex(@"if \(has (id AND has sort|sort AND has id)\) AND"));
        }
    }
}
