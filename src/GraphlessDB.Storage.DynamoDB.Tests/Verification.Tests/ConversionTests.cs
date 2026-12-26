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
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services.DynamoDB;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Covers every case of the files that LEDGER.csv has as Tested, which only convert between formats.
    /// </summary>
    [TestClass]
    [UnconditionalSuppressMessage("RequiresUnreferencedCodeAttribute", "IL2026", Justification = "The tests are not trimmed.")]
    [UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "The tests are not trimmed.")]
    public sealed partial class ConversionTests
    {
        private static readonly ImmutableList<string> s_texts = ["", " ", "text", "\"quoted\" \\ \n\t", "é 漢字 😀", "null", "S"];
        private static readonly ImmutableList<string> s_numbers = ["0", "-1.5", "99999999999999999999999999999999999999", "1E-130"];
        private static readonly ImmutableList<bool> s_booleans = [true, false];
        private static readonly string[] s_appliedNames = ["#_TxId", "#_TxA"];
        private static readonly string[] s_appliedValues = [":_TxId"];

        // One of every kind of value, with the edges of each. The lists and maps contain all of those before them.
        private static ImmutableList<AttributeValue> Values()
        {
            ImmutableList<AttributeValue> simple =
            [
                .. s_texts.Select(t => new AttributeValue { S = t }),
                .. s_numbers.Select(n => new AttributeValue { N = n }),
                .. s_booleans.Select(b => new AttributeValue { BOOL = b }),
                new() { NULL = true },
                new() { B = new MemoryStream([]) },
                new() { B = new MemoryStream([.. Enumerable.Range(0, 256).Select(b => (byte)b)]) },
                new() { SS = [.. s_texts] },
                new() { SS = ["one"] },
                new() { NS = ["2", "1", "-3.5"] },
                new() { BS = [new MemoryStream([0, 255]), new MemoryStream([1])] },
            ];
            ImmutableList<AttributeValue> nested =
            [
                .. simple,
                new() { L = [], IsLSet = true },
                new() { M = [], IsMSet = true },
                new() { L = [.. simple] },
                new() { M = s_texts.Zip(simple).ToDictionary(p => p.First, p => p.Second) },
            ];
            return [.. nested, new() { L = [.. nested] }, new() { M = nested.Select((v, i) => (v, i)).ToDictionary(p => $"k{p.i}", p => p.v) }];
        }

        [TestMethod]
        public void EveryKindOfAttributeValueIsCreatedOrRefused()
        {
            var one = new AttributeValue("a");
            var bytes = new MemoryStream([1, 2]);
            Assert.AreEqual(Show(new AttributeValue { S = " " }), Show(AttributeValueFactory.CreateS(" ")));
            Assert.AreEqual(Show(new AttributeValue { N = "-1.5" }), Show(AttributeValueFactory.CreateN("-1.5")));
            Assert.AreEqual(Show(new AttributeValue { B = bytes }), Show(AttributeValueFactory.CreateB(bytes)));
            Assert.AreEqual(Show(new AttributeValue { SS = ["a", "b"] }), Show(AttributeValueFactory.CreateSS(["a", "b"])));
            Assert.AreEqual(Show(new AttributeValue { NS = ["1", "2"] }), Show(AttributeValueFactory.CreateNS(["1", "2"])));
            Assert.AreEqual(Show(new AttributeValue { BS = [bytes] }), Show(AttributeValueFactory.CreateBS([bytes])));
            Assert.AreEqual(Show(new AttributeValue { L = [one] }), Show(AttributeValueFactory.CreateL([one])));
            Assert.AreEqual(Show(new AttributeValue { M = new() { ["k"] = one } }), Show(AttributeValueFactory.CreateM(new() { ["k"] = one })));
            foreach (var value in s_booleans)
            {
                Assert.AreEqual(Show(new AttributeValue { BOOL = value }), Show(AttributeValueFactory.CreateBOOL(value)));
                Assert.AreEqual(value, AttributeValueFactory.CreateNULL(value).NULL);
            }

            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateS(null!));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateS(""));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateN(null!));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateN(""));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateN(" "));
            Assert.ThrowsException<ArgumentNullException>(() => AttributeValueFactory.CreateB(null!));
            Assert.ThrowsException<ArgumentNullException>(() => AttributeValueFactory.CreateSS(null!));
            Assert.ThrowsException<ArgumentNullException>(() => AttributeValueFactory.CreateNS(null!));
            Assert.ThrowsException<ArgumentNullException>(() => AttributeValueFactory.CreateBS(null!));
            Assert.ThrowsException<ArgumentNullException>(() => AttributeValueFactory.CreateL(null!));
            Assert.ThrowsException<ArgumentNullException>(() => AttributeValueFactory.CreateM(null!));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateSS([]));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateNS([]));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateBS([]));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateL([]));
            Assert.ThrowsException<ArgumentException>(() => AttributeValueFactory.CreateM([]));
        }

        [TestMethod]
        public void EveryRDFTripleSurvivesBeingStored()
        {
            var service = new AmazonDynamoDBRDFTripleItemService();
            foreach (var version in new[] { null, new VersionDetail(0, 0), new VersionDetail(1, int.MaxValue), new VersionDetail(-1, 2) })
            {
                foreach (var text in s_texts)
                {
                    var triple = new RDFTriple("s" + text, "p" + text, "i" + text, text, "q" + text, version);
                    var item = service.ToAttributeMap(triple);
                    Assert.IsTrue(service.IsRDFTriple(item));
                    Assert.AreEqual(triple, service.ToRDFTriple(item));

                    // Items without these can be read
                    item.Remove("IndexedObject");
                    item.Remove("VersionDetail");
                    Assert.IsTrue(service.IsRDFTriple(item));
                    Assert.AreEqual(triple with { IndexedObject = " ", VersionDetail = null }, service.ToRDFTriple(item));

                    // But not without any of the others
                    foreach (var name in item.Keys)
                    {
                        Assert.IsFalse(service.IsRDFTriple(item.Where(a => a.Key != name).ToDictionary()));
                    }

                    var key = new RDFTripleKeyWithPartition(triple.Subject, triple.Predicate, triple.Partition);
                    Assert.AreEqual(
                        Show(new AttributeValue { M = new() { ["Subject"] = new(key.Subject), ["Predicate"] = new(key.Predicate) } }),
                        Show(new AttributeValue { M = service.ToAttributeMap(triple.AsKey()) }));
                    Assert.AreEqual(
                        Show(new AttributeValue { M = new() { ["Subject"] = new(key.Subject), ["Predicate"] = new(key.Predicate), ["Partition"] = new(key.Partition) } }),
                        Show(new AttributeValue { M = service.ToAttributeMap(key) }));
                }
            }
        }

        [TestMethod]
        public void EveryKindOfRequestGivesItsTableAndReturnValues()
        {
            var old = ReturnValue.ALL_OLD;
            var put = new TransactWriteItem { Put = new Put { TableName = "t" } };
            var update = new TransactWriteItem { Update = new Update { TableName = "t" } };
            var delete = new TransactWriteItem { Delete = new Delete { TableName = "t" } };
            var check = new TransactWriteItem { ConditionCheck = new ConditionCheck { TableName = "t" } };
            foreach (var (request, returnValues) in new (AmazonDynamoDBRequest, ReturnValue?)[]
            {
                (new GetItemRequest { TableName = "t" }, null),
                (new PutItemRequest { TableName = "t", ReturnValues = old }, old),
                (new UpdateItemRequest { TableName = "t", ReturnValues = old }, old),
                (new DeleteItemRequest { TableName = "t", ReturnValues = old }, old),
                (new PutItemRequest { TableName = "t" }, null),
                (new UpdateItemRequest { TableName = "t" }, null),
                (new DeleteItemRequest { TableName = "t" }, null),
                (new TransactWriteItemsRequest { TransactItems = [put] }, null),
                (new TransactWriteItemsRequest { TransactItems = [update] }, null),
                (new TransactWriteItemsRequest { TransactItems = [delete] }, null),
                (new TransactWriteItemsRequest { TransactItems = [check] }, null),
                (new TransactWriteItemsRequest { TransactItems = [put, update, delete, check] }, null),
            })
            {
                Assert.AreEqual("t", request.GetTableName());
                Assert.AreEqual(returnValues, request.GetReturnValues());
            }

            // More than one table, none, and no kind of write
            var other = new TransactWriteItem { Put = new Put { TableName = "other" } };
            Assert.ThrowsException<InvalidOperationException>(() => new TransactWriteItemsRequest { TransactItems = [put, other] }.GetTableName());
            Assert.ThrowsException<InvalidOperationException>(() => new TransactWriteItemsRequest { TransactItems = [] }.GetTableName());
            Assert.ThrowsException<NotSupportedException>(() => new TransactWriteItemsRequest { TransactItems = [new()] }.GetTableName());
            Assert.ThrowsException<NotSupportedException>(() => new ScanRequest { TableName = "t" }.GetTableName());
            Assert.IsNull(new ScanRequest { TableName = "t" }.GetReturnValues());
        }

        [TestMethod]
        public void EveryAttributeValueSurvivesBeingMadeImmutable()
        {
            foreach (var value in Values())
            {
                var copy = ImmutableAttributeValue.Create(value);
                Assert.AreEqual(Show(value), Show(copy.ToAttributeValue()));
                Assert.AreEqual(copy, ImmutableAttributeValue.Create(copy.ToAttributeValue()), "Equal values are equal");
            }

            // A set of one, which Values() only has of some kinds
            foreach (var one in new[] { new AttributeValue { NS = ["1"] }, new AttributeValue { SS = ["a"] }, new AttributeValue { BS = [new MemoryStream([1])] } })
            {
                Assert.AreEqual(Show(one), Show(ImmutableAttributeValue.Create(one).ToAttributeValue()));
            }

            var values = Values().Select(ImmutableAttributeValue.Create).ToImmutableList();
            Assert.AreEqual(values.Count, values.Distinct().Count(), "Different values are different");
            Assert.ThrowsException<InvalidOperationException>(() => ImmutableAttributeValue.Create(new AttributeValue()).ToAttributeValue());
            Assert.AreEqual("S:a", Show(ImmutableAttributeValue.Create(new AttributeValue { S = "a", NS = null, SS = null, BS = null }).ToAttributeValue()));
        }

        [TestMethod]
        public void Bug151EqualMapsAreEqualInAnyOrder()
        {
            // The second name has a soft hyphen, which most languages ignore when they sort
            var names = new[] { "ab", "a\u00adb" };
            var maps = new[] { names, names.Reverse() }
                .Select(order => ImmutableAttributeValue.Create(new AttributeValue { M = order.ToDictionary(n => n, n => new AttributeValue(n)), IsMSet = true }))
                .ToImmutableList();
            Assert.AreEqual(maps[0], maps[1]);
            Assert.AreEqual(maps[0].GetHashCode(), maps[1].GetHashCode());
        }

        [TestMethod]
        public void EveryAttributeValueSurvivesBeingStoredAsJson()
        {
            var options = new JsonSerializerOptions { Converters = { new AttributeValueConverter() } };
            foreach (var value in Values())
            {
                var json = JsonSerializer.Serialize(value, options);
                Assert.AreEqual(Show(value), Show(JsonSerializer.Deserialize<AttributeValue>(json, options)!), json);
            }

            // A set of one, which Values() only has of some kinds
            foreach (var one in new[] { new AttributeValue { NS = ["1"] }, new AttributeValue { SS = ["a"] }, new AttributeValue { BS = [new MemoryStream([1])] } })
            {
                var json = JsonSerializer.Serialize(one, options);
                Assert.AreEqual(Show(one), Show(JsonSerializer.Deserialize<AttributeValue>(json, options)!), json);
            }

            Assert.AreEqual("null", JsonSerializer.Serialize<AttributeValue?>(null, options));
            Assert.ThrowsException<NotSupportedException>(() => JsonSerializer.Serialize(new AttributeValue(), options));

            // As written by earlier versions
            Assert.AreEqual("B:YWI=", Show(JsonSerializer.Deserialize<AttributeValue>("""{"B":"ab"}""", options)!));
            Assert.AreEqual("BS:[YWI=]", Show(JsonSerializer.Deserialize<AttributeValue>("""{"BS":["ab"]}""", options)!));

            Assert.IsFalse(JsonSerializer.Deserialize<AttributeValue>("""{"NULL":false}""", options)!.NULL);

            // The serializer writes null itself, and always has all of the text to read
            var converter = new AttributeValueConverter();
            using var stream = new MemoryStream();
            using (var writer = new Utf8JsonWriter(stream))
            {
                converter.Write(writer, null!, options);
            }

            Assert.AreEqual("null", Encoding.UTF8.GetString(stream.ToArray()));
            Assert.ThrowsException<JsonException>(() =>
            {
                var reader = new Utf8JsonReader("""{"S":"""u8, false, default);
                reader.Read();
                converter.Read(ref reader, typeof(AttributeValue), options);
            });

            // Every kind of token where it does not belong
            foreach (var json in new[]
            {
                "1", "\"a\"", "[]", "[[]]", "{}", "{\"S\":1}", "{\"S\":null}", "{\"S\":true}", "{\"S\":false}", "{\"S\":{}}",
                "{\"BOOL\":\"a\"}", "{\"M\":\"a\"}", "{\"Other\":\"a\"}", "{\"S\":",
            })
            {
                Assert.ThrowsException<JsonException>(() => JsonSerializer.Deserialize<AttributeValue>(json, options), json);
            }

            Assert.ThrowsException<NotSupportedException>(() => JsonSerializer.Deserialize<AttributeValue>("""{"S":["a"]}""", options));
        }

        [TestMethod]
        public void EveryRequestSurvivesBeingStored()
        {
            var item = Values().Select((v, i) => (v, i)).ToDictionary(p => $"a{p.i}", p => p.v);
            var names = new Dictionary<string, string> { ["#a"] = "a" };
            var values = new Dictionary<string, AttributeValue> { [":v"] = new() { L = [.. Values()] } };
            var key = new Dictionary<string, AttributeValue> { ["id"] = new("1") };
            ImmutableList<AmazonDynamoDBRequest> requests =
            [
                new GetItemRequest { TableName = "t", Key = key, ConsistentRead = true, ProjectionExpression = "#a", ExpressionAttributeNames = names },
                new PutItemRequest { TableName = "t", Item = item, ConditionExpression = "#a = :v", ExpressionAttributeNames = names, ExpressionAttributeValues = values, ReturnValues = ReturnValue.ALL_OLD },
                new UpdateItemRequest { TableName = "t", Key = key, UpdateExpression = "SET #a = :v", ExpressionAttributeNames = names, ExpressionAttributeValues = values, ReturnValues = ReturnValue.ALL_NEW },
                new DeleteItemRequest { TableName = "t", Key = key, ConditionExpression = "#a = :v", ExpressionAttributeNames = names, ExpressionAttributeValues = values },
                new TransactGetItemsRequest { TransactItems = [new() { Get = new() { TableName = "t", Key = key, ProjectionExpression = "#a", ExpressionAttributeNames = names } }] },
                new TransactWriteItemsRequest
                {
                    TransactItems =
                    [
                        new() { Put = new() { TableName = "t", Item = item } },
                        new() { Update = new() { TableName = "t", Key = key, UpdateExpression = "SET #a = :v", ExpressionAttributeNames = names, ExpressionAttributeValues = values } },
                        new() { Delete = new() { TableName = "t", Key = key } },
                        new() { ConditionCheck = new() { TableName = "t", Key = key, ConditionExpression = "attribute_exists(id)" } },
                    ]
                },
            ];
            var serializer = new RequestRecordSerializer();
            foreach (var (request, id) in requests.Select((r, i) => (r, i)))
            {
                var record = RequestRecord.Create(id, request);
                Assert.AreSame(request, record.GetRequest());
                var bytes = serializer.Serialize(record);
                var stored = serializer.Deserialize(bytes);
                Assert.AreEqual(id, stored.Id);
                Assert.AreEqual(request.GetType(), stored.GetRequest().GetType());
                Assert.AreEqual(ShowRequest(request), ShowRequest(stored.GetRequest()));
                CollectionAssert.AreEqual(bytes, serializer.Serialize(stored));
            }

            Assert.ThrowsException<NotSupportedException>(() => RequestRecord.Create(1, new ScanRequest()));
            Assert.ThrowsException<InvalidOperationException>(() => new RequestRecord(1, null, null, null, null, null, null).GetRequest());
            Assert.ThrowsException<InvalidOperationException>(() => serializer.Deserialize(Encoding.UTF8.GetBytes("null")));
        }

        [TestMethod]
        public void EveryTransactionStateSurvivesBeingConverted()
        {
            var inner = new InvalidOperationException();
            foreach (var state in Enum.GetValues<TransactionState>())
            {
                Assert.AreEqual(state, state.ToVerified().FromVerified());

                var refusal = (Transaction.CreateNew() with { State = state }).ToRefusal("otherwise", inner);
                Assert.AreSame(inner, refusal.InnerException);
                Assert.AreEqual(
                    state switch
                    {
                        TransactionState.Active => (typeof(TransactionException), "otherwise"),
                        TransactionState.Committing => (typeof(TransactionCommittedException), "Transaction is already committing"),
                        TransactionState.Committed => (typeof(TransactionCommittedException), "Transaction is already committed"),
                        TransactionState.RollingBack => (typeof(TransactionRolledBackException), "Transaction is already rolling back"),
                        TransactionState.RolledBack => (typeof(TransactionRolledBackException), "Transaction is already rolled back"),
                        _ => throw new NotSupportedException(),
                    },
                    (refusal.GetType(), refusal.Message));
            }

            Assert.AreEqual(5, Enum.GetValues<TransactionState>().Select(s => s.ToVerified()).Distinct().Count());
            Assert.ThrowsException<NotSupportedException>(() => ((TransactionState)999).ToVerified());
        }

        [TestMethod]
        public void InvalidTransactionsAreRefused()
        {
            foreach (var id in new[] { null, "", " " })
            {
                Assert.ThrowsException<ArgumentException>(() => new TransactionId(id!));
            }

            Assert.AreEqual("a", new TransactionId("a").Id);
            TransactionAssertionException.TxAssert(true, "a", "message");
            var exception = Assert.ThrowsException<TransactionAssertionException>(() => TransactionAssertionException.TxAssert(false, "a", "message"));
            Assert.AreEqual(("a", "message"), (exception.Id, exception.Message));
        }

        /// <summary>Every way to send some of three items, in any order.</summary>
        [TestMethod]
        public void EveryCancellationReasonIsPutInRequestOrder()
        {
            var sent = new List<int[]> { Array.Empty<int>() };
            for (var length = 0; length < 3; length++)
            {
                sent.AddRange([.. sent.Where(s => s.Length == length).SelectMany(s => Enumerable.Range(0, 3).Except(s).Select(i => s.Append(i).ToArray()))]);
            }

            Assert.AreEqual(16, sent.Count);
            foreach (var indexes in sent)
            {
                var reasons = indexes.Select(i => new CancellationReason { Code = $"{i}" }).ToList();
                Assert.AreEqual(
                    string.Join(",", Enumerable.Range(0, 3).Select(i => indexes.Contains(i) ? $"{i}" : "None")),
                    string.Join(",", reasons.InRequestOrder(indexes, 3).Select(r => r.Code)));
            }

            Assert.AreEqual("None", ((List<CancellationReason>?)null).InRequestOrder([0], 1).Single().Code);
            foreach (var returns in new[] { null, ReturnValuesOnConditionCheckFailure.NONE, ReturnValuesOnConditionCheckFailure.ALL_OLD })
            {
                var isAskedFor = returns == ReturnValuesOnConditionCheckFailure.ALL_OLD;
                Assert.AreEqual(isAskedFor, new TransactWriteItem { Put = new() { ReturnValuesOnConditionCheckFailure = returns } }.ReturnsFailedItem());
                Assert.AreEqual(isAskedFor, new TransactWriteItem { Update = new() { ReturnValuesOnConditionCheckFailure = returns } }.ReturnsFailedItem());
                Assert.AreEqual(isAskedFor, new TransactWriteItem { Delete = new() { ReturnValuesOnConditionCheckFailure = returns } }.ReturnsFailedItem());
                Assert.AreEqual(isAskedFor, new TransactWriteItem { ConditionCheck = new() { ReturnValuesOnConditionCheckFailure = returns } }.ReturnsFailedItem());
            }
        }

        /// <summary>
        /// DynamoDB rejects a request that uses a name or value it does not define, or defines one that it does not use.
        /// </summary>
        [TestMethod]
        public void EveryLockedExpressionDefinesWhatItUses()
        {
            var key = ItemKey.Create("t", ImmutableDictionary<string, AttributeValue>.Empty.Add("id", new("1")));
            var id = new TransactionId("tx");
            foreach (var isTransient in new[] { false, true })
            {
                foreach (var condition in new[]
                {
                    null, "", " ", "attribute_exists(id)", "attribute_exists(#k)", "attribute_not_exists(#k) OR #o = :v", "#o = :v", "size(id) > :v",
                })
                {
                    foreach (var update in new[] { null, "SET #o = :v", "SET a = #k", "SET #o = #k, b = :v", "ADD #o :v", "REMOVE #o" })
                    {
                        // The request is one that DynamoDB would accept
                        var theirs = $"{condition} {update}";
                        var names = new Dictionary<string, string> { ["#k"] = "id", ["#o"] = "other" }.Where(n => theirs.Contains(n.Key, StringComparison.Ordinal)).ToDictionary();
                        var values = new Dictionary<string, AttributeValue> { [":v"] = new() { N = "1" } }.Where(n => theirs.Contains(n.Key, StringComparison.Ordinal)).ToDictionary();
                        var action = new LockedItemRequestAction(key, 1, RequestAction.Update);
                        var state = new ItemTransactionState(key, !isTransient, "tx", DateTime.UtcNow, isTransient, false, action);

                        var expression = LockedExpression.Create(state, id, condition, names, values, update);
                        var locked = update == null ? string.Empty : expression.AddApplied(update);

                        var message = $"{isTransient}, {condition}, {update}: {expression.Condition} {locked}";
                        var used = Words().Matches($"{expression.Condition} {locked}").Select(m => m.Value).ToHashSet();
                        CollectionAssert.AreEquivalent(used.Where(w => w[0] == '#').ToList(), expression.Names.Keys, message);
                        CollectionAssert.AreEquivalent(used.Where(w => w[0] == ':').ToList(), expression.Values.Keys, message);
                        StringAssert.Contains(expression.Condition, "#_TxId = :_TxId AND attribute_not_exists(#_TxA)", message, StringComparison.Ordinal);
                        Assert.AreEqual("tx", expression.Values[":_TxId"].S);
                        Assert.IsFalse(isTransient && Regex.IsMatch(expression.Condition, @"\bid\b|#k\b"), message);
                        if (string.IsNullOrWhiteSpace(condition))
                        {
                            Assert.AreEqual("#_TxId = :_TxId AND attribute_not_exists(#_TxA)", expression.Condition, message);
                        }
                        else if (!isTransient || !Regex.IsMatch(condition, @"\bid\b|#k\b"))
                        {
                            StringAssert.Contains(expression.Condition, condition, message, StringComparison.Ordinal);
                        }
                    }
                }
            }

            var applied = LockedExpression.AlreadyApplied(id);
            Assert.AreEqual("#_TxId = :_TxId AND attribute_exists(#_TxA)", applied.Condition);
            CollectionAssert.AreEquivalent(s_appliedNames, applied.Names.Keys);
            CollectionAssert.AreEquivalent(s_appliedValues, applied.Values.Keys);
        }

        /// <summary>
        /// ItemProjectionDynamoDBLocalTests has the same, checked against DynamoDB.
        /// </summary>
        [TestMethod]
        [DataRow(null, "{id:S:1,l:[S:a,{b:S:c,d:S:e},[S:f,S:g]],m:{n:{p:S:q},r.s:S:t},s:S:u}")]
        [DataRow(" ", "{id:S:1,l:[S:a,{b:S:c,d:S:e},[S:f,S:g]],m:{n:{p:S:q},r.s:S:t},s:S:u}")]
        [DataRow("s", "{s:S:u}")]
        [DataRow("id, s", "{id:S:1,s:S:u}")]
        [DataRow("nothing", "{}")]
        [DataRow("m", "{m:{n:{p:S:q},r.s:S:t}}")]
        [DataRow("m.n", "{m:{n:{p:S:q}}}")]
        [DataRow("m.n.p, m.#rs", "{m:{n:{p:S:q},r.s:S:t}}")]
        [DataRow("m.nothing", "{}")]
        [DataRow("s.a", "{}")]
        [DataRow("s[0]", "{}")]
        [DataRow("m[0]", "{}")]
        [DataRow("l.a", "{}")]
        [DataRow("l[1].b", "{l:[{b:S:c}]}")]
        [DataRow("l[2], l[0]", "{l:[S:a,[S:f,S:g]]}")]
        [DataRow("l [ 2 ][1]", "{l:[[S:g]]}")]
        [DataRow("l[9]", "{}")]
        public void EveryKindOfProjectionIsApplied(string? expression, string expected)
        {
            var item = new Dictionary<string, AttributeValue>
            {
                ["id"] = new("1"),
                ["s"] = new("u"),
                ["m"] = new() { M = new() { ["n"] = new() { M = new() { ["p"] = new("q") } }, ["r.s"] = new("t") } },
                ["l"] = new() { L = [new("a"), new() { M = new() { ["b"] = new("c"), ["d"] = new("e") } }, new() { L = [new("f"), new("g")] }] },
            };
            var names = new Dictionary<string, string> { ["#rs"] = "r.s" };
            var projection = new ItemProjection(expression, names, ["id"]);
            Assert.AreEqual(expected, Show(new AttributeValue { M = projection.Apply(item), IsMSet = true })["M:".Length..].Replace("M:", "", StringComparison.Ordinal).Replace("L:", "", StringComparison.Ordinal));

            // The key is asked for as well, unless it already is, and then removed
            var isAll = string.IsNullOrWhiteSpace(expression);
            var isKeyAdded = !isAll && !expression!.Contains("id", StringComparison.Ordinal);
            var ours = ItemAttributeName.Values.Select(v => $"#{v.Value}").ToImmutableList();
            Assert.AreEqual(isAll ? null : string.Join(", ", [.. ours, expression, .. isKeyAdded ? new[] { "#_Key0" } : []]), projection.RequestExpression);
            Assert.IsTrue(isAll || ItemAttributeName.Values.All(v => projection.RequestNames.GetValueOrDefault($"#{v.Value}") == v.Value));
            Assert.AreEqual(isKeyAdded, projection.RequestNames.TryGetValue("#_Key0", out var name) && name == "id");
            var left = projection.RemoveAdded(item);
            CollectionAssert.AreEquivalent(item.Keys.Where(k => !isKeyAdded || k != "id").ToList(), left.Keys);
            Assert.AreEqual(!isKeyAdded, ReferenceEquals(item, left), "Nothing is copied unless something has to be removed");
            Assert.AreEqual(isAll ? 0 : 5 + (isKeyAdded ? 1 : 0), projection.RequestNames.Count);
            Assert.IsFalse(new ItemProjection(expression, names).RequestNames.ContainsKey("#_Key0"));
        }

        private static string Show(AttributeValue value)
        {
            static string Bytes(MemoryStream stream)
            {
                return Convert.ToBase64String(stream.ToArray());
            }

            return value switch
            {
                { S: not null } => $"S:{value.S}",
                { N: not null } => $"N:{value.N}",
                { B: not null } => $"B:{Bytes(value.B)}",
                { IsBOOLSet: true } => $"BOOL:{value.BOOL}",
                { NULL: true } => "NULL",
                { SS.Count: > 0 } => $"SS:[{string.Join(",", value.SS)}]",
                { NS.Count: > 0 } => $"NS:[{string.Join(",", value.NS)}]",
                { BS.Count: > 0 } => $"BS:[{string.Join(",", value.BS.Select(Bytes))}]",
                { IsLSet: true } => $"L:[{string.Join(",", value.L.Select(Show))}]",
                { IsMSet: true } => $"M:{{{string.Join(",", value.M.OrderBy(a => a.Key, StringComparer.Ordinal).Select(a => $"{a.Key}:{Show(a.Value)}"))}}}",
                _ => "nothing",
            };
        }

        // Every property that is set, whatever the type of the request
        private static string ShowRequest(object? value)
        {
            return value switch
            {
                null => string.Empty,
                AttributeValue attribute => Show(attribute),
                string or bool or int or Amazon.Runtime.ConstantClass => value.ToString()!,
                System.Collections.IDictionary map => $"{{{string.Join(",", map.Keys.Cast<string>().Order(StringComparer.Ordinal).Select(k => $"{k}={ShowRequest(map[k])}"))}}}",
                System.Collections.IEnumerable list => $"[{string.Join(",", list.Cast<object>().Select(ShowRequest))}]",
                _ => $"({string.Join(",", value.GetType().GetProperties().Where(p => p.DeclaringType == value.GetType()).Select(p => $"{p.Name}={ShowRequest(p.GetValue(value))}"))})",
            };
        }

        [GeneratedRegex("[#:][A-Za-z0-9_]+")]
        private static partial Regex Words();
    }
}
