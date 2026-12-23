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
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// The rows behind one or more <see cref="InMemoryDynamoDB"/> clients. All tables use a single string hash key.
    /// </summary>
    internal sealed class InMemoryTables(ImmutableDictionary<string, string> keyNamesByTable)
    {
        private readonly object _lock = new();
        private readonly Dictionary<(string Table, string Key), Dictionary<string, AttributeValue>> _rows = [];

        public ImmutableDictionary<string, string> KeyNamesByTable { get; } = keyNamesByTable;

        public Dictionary<string, AttributeValue> Read(string table, Dictionary<string, AttributeValue> key)
        {
            lock (_lock)
            {
                return _rows.TryGetValue(RowKey(table, key), out var row) ? new(row) : [];
            }
        }

        public List<Dictionary<string, AttributeValue>> ReadAll(string table)
        {
            lock (_lock)
            {
                return _rows.Where(r => r.Key.Table == table).Select(r => new Dictionary<string, AttributeValue>(r.Value)).ToList();
            }
        }

        // Applies every write, or none of them. Returns the rows whose condition failed (null where it held).
        public List<Dictionary<string, AttributeValue>?> Write(List<RowWrite> writes)
        {
            lock (_lock)
            {
                var failures = writes
                    .Select(w =>
                    {
                        var row = _rows.GetValueOrDefault(RowKey(w.Table, w.Key)) ?? [];
                        return w.Condition(row) ? null : new Dictionary<string, AttributeValue>(row);
                    })
                    .ToList();

                if (failures.All(f => f == null))
                {
                    foreach (var write in writes)
                    {
                        var rowKey = RowKey(write.Table, write.Key);
                        var updated = write.Update(new(_rows.GetValueOrDefault(rowKey) ?? write.Key));
                        if (updated == null)
                        {
                            _rows.Remove(rowKey);
                        }
                        else
                        {
                            _rows[rowKey] = updated;
                        }
                    }
                }

                return failures;
            }
        }

        public Dictionary<string, AttributeValue> KeyOf(string table, Dictionary<string, AttributeValue> item)
        {
            var name = KeyNamesByTable[table];
            return new() { [name] = item[name] };
        }

        private (string Table, string Key) RowKey(string table, Dictionary<string, AttributeValue> key)
        {
            return (table, key[KeyNamesByTable[table]].S);
        }
    }

    internal sealed record RowWrite(
        string Table,
        Dictionary<string, AttributeValue> Key,
        Func<Dictionary<string, AttributeValue>, bool> Condition,
        Func<Dictionary<string, AttributeValue>, Dictionary<string, AttributeValue>?> Update);

    /// <summary>
    /// A DynamoDB client over <see cref="InMemoryTables"/> supporting just the calls and expressions used by the
    /// transaction protocol. Anything else throws, so that a test cannot pass by an expression being ignored.
    /// </summary>
#pragma warning disable CA1852 // DispatchProxy generates a subclass at run time
    internal class InMemoryDynamoDB : DispatchProxy
#pragma warning restore CA1852
    {
        private InMemoryTables _tables = null!;
        private Func<object, Task> _beforeRequest = null!;

        // beforeRequest runs before each request is executed, which lets a test pause this client there.
        public static IAmazonDynamoDB Create(InMemoryTables tables, Func<object, Task> beforeRequest)
        {
            var client = Create<IAmazonDynamoDB, InMemoryDynamoDB>();
            ((InMemoryDynamoDB)(object)client)._tables = tables;
            ((InMemoryDynamoDB)(object)client)._beforeRequest = beforeRequest;
            return client;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
        {
            return args?.FirstOrDefault() switch
            {
                GetItemRequest r => RunAsync(r, () => Get(r)),
                PutItemRequest r => RunAsync(r, () => Put(r)),
                UpdateItemRequest r => RunAsync(r, () => Update(r)),
                DeleteItemRequest r => RunAsync(r, () => Delete(r)),
                ScanRequest r => RunAsync(r, () => Scan(r)),
                TransactGetItemsRequest r => RunAsync(r, () => TransactGet(r)),
                TransactWriteItemsRequest r => RunAsync(r, () => TransactWrite(r)),
                DescribeTableRequest r => RunAsync(r, () => new DescribeTableResponse
                {
                    Table = new TableDescription
                    {
                        TableName = r.TableName,
                        KeySchema = [new KeySchemaElement(_tables.KeyNamesByTable[r.TableName], KeyType.HASH)]
                    }
                }),
                _ => throw new NotSupportedException(targetMethod?.Name),
            };
        }

        private async Task<T> RunAsync<T>(object request, Func<T> execute)
        {
            await _beforeRequest(request);
            return execute();
        }

        private GetItemResponse Get(GetItemRequest r)
        {
            var row = _tables.Read(r.TableName, r.Key);
            return new GetItemResponse { Item = row, IsItemSet = row.Count > 0 };
        }

        private PutItemResponse Put(PutItemRequest r)
        {
            WriteOne(PutWrite(r.TableName, r.Item, r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues));
            return new PutItemResponse();
        }

        private UpdateItemResponse Update(UpdateItemRequest r)
        {
            WriteOne(UpdateWrite(r.TableName, r.Key, r.UpdateExpression, r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues));
            return new UpdateItemResponse();
        }

        private DeleteItemResponse Delete(DeleteItemRequest r)
        {
            WriteOne(new RowWrite(
                r.TableName,
                r.Key,
                row => (r.Expected ?? []).All(e => AreEqual(row.GetValueOrDefault(e.Key), e.Value.Value))
                    && Condition(row, r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues),
                _ => null));
            return new DeleteItemResponse();
        }

        private ScanResponse Scan(ScanRequest r)
        {
            return new ScanResponse
            {
                Items = _tables
                    .ReadAll(r.TableName)
                    .Select(row => row
                        .Where(a => r.AttributesToGet == null || r.AttributesToGet.Count == 0 || r.AttributesToGet.Contains(a.Key))
                        .ToDictionary(a => a.Key, a => a.Value))
                    .ToList()
            };
        }

        private TransactGetItemsResponse TransactGet(TransactGetItemsRequest r)
        {
            return new TransactGetItemsResponse
            {
                Responses = r.TransactItems
                    .Select(i => new ItemResponse { Item = _tables.Read(i.Get.TableName, i.Get.Key) })
                    .ToList()
            };
        }

        private TransactWriteItemsResponse TransactWrite(TransactWriteItemsRequest r)
        {
            if (r.TransactItems.Count > 100)
            {
                throw new AmazonDynamoDBException("Member must have length less than or equal to 100");
            }

            var failures = _tables.Write(r.TransactItems.Select(ToRowWrite).ToList());
            if (failures.Any(f => f != null))
            {
                throw new TransactionCanceledException("Transaction cancelled")
                {
                    CancellationReasons = failures
                        .Select(f => new CancellationReason { Code = f == null ? "None" : "ConditionalCheckFailed", Item = f })
                        .ToList()
                };
            }

            return new TransactWriteItemsResponse();
        }

        private RowWrite ToRowWrite(TransactWriteItem i)
        {
            if (i.Put != null)
            {
                return PutWrite(i.Put.TableName, i.Put.Item, i.Put.ConditionExpression, i.Put.ExpressionAttributeNames, i.Put.ExpressionAttributeValues);
            }

            if (i.Update != null)
            {
                return UpdateWrite(i.Update.TableName, i.Update.Key, i.Update.UpdateExpression, i.Update.ConditionExpression, i.Update.ExpressionAttributeNames, i.Update.ExpressionAttributeValues);
            }

            if (i.Delete != null)
            {
                return new RowWrite(
                    i.Delete.TableName,
                    i.Delete.Key,
                    row => Condition(row, i.Delete.ConditionExpression, i.Delete.ExpressionAttributeNames, i.Delete.ExpressionAttributeValues),
                    _ => null);
            }

            return new RowWrite(
                i.ConditionCheck.TableName,
                i.ConditionCheck.Key,
                row => Condition(row, i.ConditionCheck.ConditionExpression, i.ConditionCheck.ExpressionAttributeNames, i.ConditionCheck.ExpressionAttributeValues),
                row => row.Count > i.ConditionCheck.Key.Count ? row : null);
        }

        private RowWrite PutWrite(
            string table,
            Dictionary<string, AttributeValue> item,
            string? condition,
            Dictionary<string, string>? names,
            Dictionary<string, AttributeValue>? values)
        {
            return new RowWrite(
                table,
                _tables.KeyOf(table, item),
                row => Condition(row, condition, names, values),
                _ => new Dictionary<string, AttributeValue>(item));
        }

        private static RowWrite UpdateWrite(
            string table,
            Dictionary<string, AttributeValue> key,
            string update,
            string? condition,
            Dictionary<string, string>? names,
            Dictionary<string, AttributeValue>? values)
        {
            return new RowWrite(
                table,
                key,
                row => Condition(row, condition, names, values),
                row => ApplyUpdate(row, update, names ?? [], values ?? []));
        }

        private void WriteOne(RowWrite write)
        {
            if (_tables.Write([write])[0] != null)
            {
                throw new ConditionalCheckFailedException("The conditional request failed");
            }
        }

        private static Dictionary<string, AttributeValue> ApplyUpdate(
            Dictionary<string, AttributeValue> row,
            string expression,
            Dictionary<string, string> names,
            Dictionary<string, AttributeValue> values)
        {
            var clauses = Regex.Split(expression.Trim(), @"\b(SET|REMOVE|ADD)\b").Select(c => c.Trim()).Where(c => c.Length > 0).ToList();
            for (var i = 0; i < clauses.Count; i += 2)
            {
                foreach (var part in clauses[i + 1].Split(',').Select(p => p.Trim()))
                {
                    switch (clauses[i])
                    {
                        case "SET":
                            var sides = part.Split('=').Select(s => s.Trim()).ToArray();
                            row[Name(sides[0], names)] = values[sides[1]];
                            break;
                        case "REMOVE":
                            row.Remove(Name(part, names));
                            break;
                        case "ADD":
                            var operands = part.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                            var name = Name(operands[0], names);
                            var added = values[operands[1]].BS;
                            row[name] = new AttributeValue { BS = [.. row.GetValueOrDefault(name)?.BS ?? [], .. added] };
                            break;
                        default:
                            throw new NotSupportedException(expression);
                    }
                }
            }

            return row;
        }

        private static bool Condition(
            Dictionary<string, AttributeValue> row,
            string? expression,
            Dictionary<string, string>? names,
            Dictionary<string, AttributeValue>? values)
        {
            if (string.IsNullOrWhiteSpace(expression))
            {
                return true;
            }

            var tokens = new Queue<string>(Regex.Matches(expression, @"[()=]|[^\s()=]+").Select(m => m.Value));
            var result = Or();
            return tokens.Count == 0 ? result : throw new NotSupportedException(expression);

            bool Or()
            {
                var value = And();
                while (tokens.TryPeek(out var t) && t == "OR")
                {
                    tokens.Dequeue();
                    value |= And();
                }

                return value;
            }

            bool And()
            {
                var value = Term();
                while (tokens.TryPeek(out var t) && t == "AND")
                {
                    tokens.Dequeue();
                    value &= Term();
                }

                return value;
            }

            bool Term()
            {
                var token = tokens.Dequeue();
                if (token == "(")
                {
                    var value = Or();
                    Expect(")");
                    return value;
                }

                if (token is "attribute_exists" or "attribute_not_exists")
                {
                    Expect("(");
                    var exists = row.ContainsKey(Name(tokens.Dequeue(), names ?? []));
                    Expect(")");
                    return exists == (token == "attribute_exists");
                }

                Expect("=");
                return AreEqual(row.GetValueOrDefault(Name(token, names ?? [])), (values ?? [])[tokens.Dequeue()]);
            }

            void Expect(string expected)
            {
                if (tokens.Dequeue() != expected)
                {
                    throw new NotSupportedException(expression);
                }
            }
        }

        private static string Name(string token, Dictionary<string, string> names)
        {
            return token.StartsWith('#') ? names[token] : token;
        }

        private static bool AreEqual(AttributeValue? a, AttributeValue b)
        {
            return a != null && a.S == b.S && a.N == b.N;
        }
    }
}
