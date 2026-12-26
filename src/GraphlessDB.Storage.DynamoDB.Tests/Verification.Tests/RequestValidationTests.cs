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
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Which requests a transaction refuses, before it asks DynamoDB for anything, for every kind of request.
    /// </summary>
    [TestClass]
    public sealed class RequestValidationTests
    {
        private const string Reserved = "Request must not contain a reserved attribute";
        private const string NoTable = "TableName must not be null";
        private const string NoKey = "The request key cannot be empty";
        private const string Legacy = "Legacy attributes on requests are not supported";

        private static readonly string s_lock = ItemAttributeName.TXID.Value;

        // The parts that requests have in common
        private sealed record Parts(
            string Table, Dictionary<string, AttributeValue> Key, string? Condition, string? Expression, Dictionary<string, string>? Names);

        private static Parts Valid()
        {
            return new("items", new() { ["id"] = new("a") }, null, null, null);
        }

        private static TransactWriteItemsRequest Write(TransactWriteItem item)
        {
            return new() { TransactItems = [item] };
        }

        private static readonly Dictionary<string, Func<Parts, AmazonDynamoDBRequest>> s_kinds = new()
        {
            ["Get"] = p => new GetItemRequest { TableName = p.Table, Key = p.Key, ProjectionExpression = p.Expression, ExpressionAttributeNames = p.Names },
            ["Put"] = p => new PutItemRequest { TableName = p.Table, Item = p.Key, ConditionExpression = p.Condition, ExpressionAttributeNames = p.Names },
            ["Update"] = p => new UpdateItemRequest { TableName = p.Table, Key = p.Key, ConditionExpression = p.Condition, UpdateExpression = p.Expression, ExpressionAttributeNames = p.Names },
            ["Delete"] = p => new DeleteItemRequest { TableName = p.Table, Key = p.Key, ConditionExpression = p.Condition, ExpressionAttributeNames = p.Names },
            ["TransactGet"] = p => new TransactGetItemsRequest { TransactItems = [new() { Get = new Get { TableName = p.Table, Key = p.Key, ProjectionExpression = p.Expression, ExpressionAttributeNames = p.Names } }] },
            ["TransactCheck"] = p => Write(new() { ConditionCheck = new ConditionCheck { TableName = p.Table, Key = p.Key, ConditionExpression = p.Condition, ExpressionAttributeNames = p.Names } }),
            ["TransactPut"] = p => Write(new() { Put = new Put { TableName = p.Table, Item = p.Key, ConditionExpression = p.Condition, ExpressionAttributeNames = p.Names } }),
            ["TransactUpdate"] = p => Write(new() { Update = new Update { TableName = p.Table, Key = p.Key, ConditionExpression = p.Condition, UpdateExpression = p.Expression, ExpressionAttributeNames = p.Names } }),
            ["TransactDelete"] = p => Write(new() { Delete = new Delete { TableName = p.Table, Key = p.Key, ConditionExpression = p.Condition, ExpressionAttributeNames = p.Names } }),
        };

        // Why it was refused, or nothing if it got as far as asking for the transaction
        private static async Task<string> SendAsync(AmazonDynamoDBRequest request)
        {
            using var client = new TransactionClient(new InMemoryTables(ImmutableDictionary<string, string>.Empty.Add("items", "id")));
            var isAsked = false;
            client.BeforeRequest = _ =>
            {
                isAsked = true;
                throw new TimeoutException();
            };
            var id = new TransactionId("tx");
            try
            {
                await (request switch
                {
                    GetItemRequest r => client.Db.GetItemAsync(id, r, default),
                    PutItemRequest r => client.Db.PutItemAsync(id, r, default),
                    UpdateItemRequest r => client.Db.UpdateItemAsync(id, r, default),
                    DeleteItemRequest r => client.Db.DeleteItemAsync(id, r, default),
                    TransactGetItemsRequest r => client.Db.TransactGetItemsAsync(id, r, default),
                    TransactWriteItemsRequest r => (Task)client.Db.TransactWriteItemsAsync(id, r, default),
                    _ => throw new ArgumentException("Unknown request", nameof(request)),
                });
            }
            catch (TimeoutException)
            {
                Assert.IsTrue(isAsked);
                return "";
            }
            catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException)
            {
                Assert.IsFalse(isAsked);
                return ex.Message;
            }

            throw new InvalidOperationException("It was neither refused nor sent");
        }

        [TestMethod]
        public async Task EveryPartOfEveryKindOfRequestIsChecked()
        {
            foreach (var (kind, create) in s_kinds)
            {
                var isPut = kind.EndsWith("Put", StringComparison.Ordinal);
                var hasCondition = !kind.EndsWith("Get", StringComparison.Ordinal);
                var hasExpression = !hasCondition || kind.EndsWith("Update", StringComparison.Ordinal);
                var valid = Valid();
                foreach (var (name, parts, expected) in new[]
                {
                    ("nothing else", valid, ""),
                    ("blank expressions", valid with { Condition = " ", Expression = " " }, ""),
                    ("expressions", valid with { Condition = "#v = :v", Expression = "#v", Names = new() { ["#v"] = "v" } }, ""),
                    ("no table", valid with { Table = " " }, NoTable),
                    ("no key", valid with { Key = [] }, isPut ? "" : NoKey),
                    ("reserved key", valid with { Key = new() { ["id"] = new("a"), [s_lock] = new("b") } }, Reserved),
                    ("reserved condition", valid with { Condition = $"{s_lock} = :v" }, hasCondition ? Reserved : ""),
                    ("reserved expression", valid with { Expression = $"id, {s_lock}" }, hasExpression ? Reserved : ""),
                    ("reserved name", valid with { Names = new() { ["#v"] = "v", ["#w"] = s_lock } }, Reserved),
                })
                {
                    Assert.AreEqual(expected, await SendAsync(create(parts)), $"{kind} with {name}");
                }
            }
        }

        [TestMethod]
        public async Task NoListOfItemsHasNothingToRefuse()
        {
            Assert.AreEqual("", await SendAsync(new TransactGetItemsRequest { TransactItems = null }));
            Assert.AreEqual("", await SendAsync(new TransactWriteItemsRequest { TransactItems = null }));
        }

        [TestMethod]
        public async Task OneItemOfManyIsEnoughToRefuse()
        {
            var valid = Valid();
            foreach (var (parts, expected) in new[]
            {
                (valid, ""),
                (valid with { Table = " " }, NoTable),
                (valid with { Key = [] }, NoKey),
                (valid with { Names = new() { ["#v"] = s_lock } }, Reserved),
            })
            {
                foreach (var kind in new[] { "TransactGet", "TransactCheck", "TransactUpdate", "TransactDelete" })
                {
                    var other = valid with { Key = new() { ["id"] = new("b") } };
                    AmazonDynamoDBRequest request = kind == "TransactGet"
                        ? new TransactGetItemsRequest { TransactItems = [.. new[] { other, parts }.SelectMany(p => ((TransactGetItemsRequest)s_kinds[kind](p)).TransactItems)] }
                        : new TransactWriteItemsRequest { TransactItems = [.. new[] { other, parts }.SelectMany(p => ((TransactWriteItemsRequest)s_kinds[kind](p)).TransactItems)] };
                    Assert.AreEqual(expected, await SendAsync(request), $"{kind}: {expected}");
                }
            }
        }

        [TestMethod]
        public async Task ReadsWithoutATransactionAreAlsoChecked()
        {
            using var client = new TransactionClient(new InMemoryTables(ImmutableDictionary<string, string>.Empty.Add("items", "id")));
            foreach (var level in new[] { IsolationLevel.Committed, IsolationLevel.UnCommitted })
            {
                var parts = Valid() with { Expression = s_lock };
                foreach (var send in new Func<Task>[]
                {
                    () => client.Db.GetItemAsync(level, (GetItemRequest)s_kinds["Get"](parts), default),
                    () => client.Db.TransactGetItemsAsync(level, (TransactGetItemsRequest)s_kinds["TransactGet"](parts), default),
                })
                {
                    Assert.AreEqual(Reserved, (await Assert.ThrowsExceptionAsync<InvalidOperationException>(send)).Message);
                }
            }
        }

        [TestMethod]
        public async Task OnlyValuesThatCanBeReturnedCanBeAskedFor()
        {
            foreach (var (value, put, update) in new (ReturnValue?, bool, bool)[]
            {
                (null, true, true),
                (ReturnValue.NONE, true, true),
                (ReturnValue.ALL_OLD, true, true),
                (ReturnValue.ALL_NEW, false, true),
                (ReturnValue.UPDATED_OLD, false, false),
                (ReturnValue.UPDATED_NEW, false, false),
            })
            {
                var refusal = $"ReturnValues {value} is not supported";
                var putRequest = (PutItemRequest)s_kinds["Put"](Valid());
                putRequest.ReturnValues = value;
                Assert.AreEqual(put ? "" : refusal, await SendAsync(putRequest));
                var updateRequest = (UpdateItemRequest)s_kinds["Update"](Valid());
                updateRequest.ReturnValues = value;
                Assert.AreEqual(update ? "" : refusal, await SendAsync(updateRequest));
            }
        }

        [TestMethod]
        public async Task LegacyPartsAreRefused()
        {
            var expected = new Dictionary<string, ExpectedAttributeValue> { ["v"] = new() };
            var parts = Valid();
            foreach (var request in new AmazonDynamoDBRequest[]
            {
                new GetItemRequest { TableName = parts.Table, Key = parts.Key, AttributesToGet = ["v"] },
                new PutItemRequest { TableName = parts.Table, Item = parts.Key, Expected = expected },
                new PutItemRequest { TableName = parts.Table, Item = parts.Key, ConditionalOperator = ConditionalOperator.AND },
                new UpdateItemRequest { TableName = parts.Table, Key = parts.Key, Expected = expected },
                new UpdateItemRequest { TableName = parts.Table, Key = parts.Key, ConditionalOperator = ConditionalOperator.AND },
                new UpdateItemRequest { TableName = parts.Table, Key = parts.Key, AttributeUpdates = new() { ["v"] = new() } },
                new DeleteItemRequest { TableName = parts.Table, Key = parts.Key, Expected = expected },
                new DeleteItemRequest { TableName = parts.Table, Key = parts.Key, ConditionalOperator = ConditionalOperator.AND },
            })
            {
                Assert.AreEqual(Legacy, await SendAsync(request), request.GetType().Name);
            }
        }
    }
}
