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
using System.IO;
using System.Globalization;
using System.Linq;
using System.Net;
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
    internal sealed class InMemoryTables(
        ImmutableDictionary<string, string> keyNamesByTable,
        ImmutableDictionary<string, string>? indexKeyNamesByTable = null)
    {
        private readonly object _lock = new();
        private readonly Dictionary<(string Table, string Key), Dictionary<string, AttributeValue>> _rows = [];

        public ImmutableDictionary<string, string> KeyNamesByTable { get; } = keyNamesByTable;

        // A string attribute which is the key of an index, for tables that have one
        public ImmutableDictionary<string, string> IndexKeyNamesByTable { get; } = indexKeyNamesByTable ?? ImmutableDictionary<string, string>.Empty;

        public Dictionary<string, AttributeValue> Read(string table, Dictionary<string, AttributeValue> key)
        {
            lock (_lock)
            {
                return _rows.TryGetValue(RowKey(table, key), out var row) ? Clone(row) : [];
            }
        }

        public List<Dictionary<string, AttributeValue>> ReadAll(string table)
        {
            lock (_lock)
            {
                return _rows.Where(r => r.Key.Table == table).Select(r => Clone(r.Value)).ToList();
            }
        }

        // Nothing else reads or writes meanwhile, as each DynamoDB request happens at one instant
        public T RunAlone<T>(Func<T> request)
        {
            lock (_lock)
            {
                return request();
            }
        }

        // Applies every write, or none of them. Returns the outcome of each, in order.
        public List<RowResult> Write(List<RowWrite> writes)
        {
            lock (_lock)
            {
                var results = writes
                    .Select(w =>
                    {
                        var row = _rows.GetValueOrDefault(RowKey(w.Table, w.Key)) ?? [];
                        if (!w.Condition(Clone(row)))
                        {
                            return new RowResult(ConditionalCheckFailed, null, Clone(row), []);
                        }

                        var updated = w.Update == null ? row : w.Update(Clone(row.Count == 0 ? w.Key : row));
                        return new RowResult(Validate(w.Table, updated), updated == null ? null : Clone(updated), Clone(row), Clone(updated ?? []));
                    })
                    .ToList();

                if (results.All(r => r.Error == null))
                {
                    foreach (var (write, result) in writes.Zip(results).Where(w => w.First.Update != null))
                    {
                        if (result.Stored == null)
                        {
                            _rows.Remove(RowKey(write.Table, write.Key));
                        }
                        else
                        {
                            _rows[RowKey(write.Table, write.Key)] = result.Stored;
                        }
                    }
                }

                return results;
            }
        }

        public Dictionary<string, AttributeValue> KeyOf(string table, Dictionary<string, AttributeValue> item)
        {
            return KeyNamesByTable.TryGetValue(table ?? string.Empty, out var name) && item.TryGetValue(name, out var value)
                ? new() { [name] = value }
                : [];
        }

        public const string ConditionalCheckFailed = "ConditionalCheckFailed";

        private string? Validate(string table, Dictionary<string, AttributeValue>? row)
        {
            return row != null
                && IndexKeyNamesByTable.TryGetValue(table, out var index)
                && row.TryGetValue(index, out var value)
                && value.S == null
                ? $"One or more parameter values were invalid: Type mismatch for Index Key {index} Expected: S"
                : null;
        }

        private (string Table, string Key) RowKey(string table, Dictionary<string, AttributeValue> key)
        {
            if (string.IsNullOrEmpty(table) || !KeyNamesByTable.TryGetValue(table, out var name))
            {
                throw new ResourceNotFoundException($"Cannot do operations on a non-existent table: {table}");
            }

            return key.TryGetValue(name, out var value) && value.S != null
                ? (table, value.S)
                : throw InMemoryDynamoDB.ValidationException("The provided key element does not match the schema");
        }

        // Rows are copied in and out, as they would be by a network call
        private static Dictionary<string, AttributeValue> Clone(Dictionary<string, AttributeValue> row)
        {
            return row.ToDictionary(a => a.Key, a => Clone(a.Value));
        }

        private static AttributeValue Clone(AttributeValue value)
        {
            var clone = new AttributeValue
            {
                S = value.S,
                N = value.N,
                SS = [.. value.SS ?? []],
                NS = [.. value.NS ?? []],
                BS = [.. (value.BS ?? []).Select(Clone)],
            };

            if (value.B != null)
            {
                clone.B = Clone(value.B);
            }

            if (value.IsBOOLSet)
            {
                clone.BOOL = value.BOOL;
            }

            if (value.NULL)
            {
                clone.NULL = true;
            }

            if (value.IsLSet)
            {
                clone.L = [.. value.L.Select(Clone)];
                clone.IsLSet = true;
            }

            if (value.IsMSet)
            {
                clone.M = Clone(value.M);
                clone.IsMSet = true;
            }

            return clone;
        }

        private static MemoryStream Clone(MemoryStream value)
        {
            return new MemoryStream(value.ToArray());
        }
    }

    // Update is null if the row is only checked, and returns null to delete it
    internal sealed record RowWrite(
        string Table,
        Dictionary<string, AttributeValue> Key,
        Func<Dictionary<string, AttributeValue>, bool> Condition,
        Func<Dictionary<string, AttributeValue>, Dictionary<string, AttributeValue>?>? Update,
        bool ReturnsFailedRow = false);

    internal sealed record RowResult(
        string? Error,
        Dictionary<string, AttributeValue>? Stored,
        Dictionary<string, AttributeValue> Old,
        Dictionary<string, AttributeValue> New);

    /// <summary>
    /// A DynamoDB client over <see cref="InMemoryTables"/> supporting just the calls and expressions used by the
    /// transaction protocol. Anything else throws, so that a test cannot pass by an expression being ignored.
    /// InMemoryIntegrationTests runs the same tests against this as DynamoDBLocalTests does against DynamoDB Local.
    /// Known differences: it rejects only some reserved words, and has no size or throughput limits.
    /// </summary>
#pragma warning disable CA1852 // DispatchProxy generates a subclass at run time
    internal class InMemoryDynamoDB : DispatchProxy
#pragma warning restore CA1852
    {
        private InMemoryTables _tables = null!;
        private Func<object, Task> _beforeRequest = null!;
        private Action<object, Exception?>? _afterRequest;
        private Func<object, bool>? _isUnprocessed;

        // beforeRequest runs before each request is executed, which lets a test pause this client there. afterRequest runs
        // before anything else can happen, with the exception if it failed, and can throw one instead of giving the response.
        // isUnprocessed can leave part of a batch for the caller to ask for again.
        public static IAmazonDynamoDB Create(InMemoryTables tables, Func<object, Task> beforeRequest, Action<object, Exception?>? afterRequest = null, Func<object, bool>? isUnprocessed = null)
        {
            var client = Create<IAmazonDynamoDB, InMemoryDynamoDB>();
            ((InMemoryDynamoDB)(object)client)._tables = tables;
            ((InMemoryDynamoDB)(object)client)._beforeRequest = beforeRequest;
            ((InMemoryDynamoDB)(object)client)._afterRequest = afterRequest;
            ((InMemoryDynamoDB)(object)client)._isUnprocessed = isUnprocessed;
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
                BatchGetItemRequest r => BatchGetAsync(r),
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
            return _tables.RunAlone(() =>
            {
                T response;
                try
                {
                    response = execute();
                }
                catch (Exception ex)
                {
                    _afterRequest?.Invoke(request, ex);
                    throw;
                }

                _afterRequest?.Invoke(request, null);
                return response;
            });
        }

        public static AmazonDynamoDBException ValidationException(string message)
        {
            return new AmazonDynamoDBException(message) { ErrorCode = "ValidationException", StatusCode = HttpStatusCode.BadRequest };
        }

        private GetItemResponse Get(GetItemRequest r)
        {
            CheckNames(r.ExpressionAttributeNames, null, r.ProjectionExpression);
            var row = _tables.Read(r.TableName, r.Key);
            return new GetItemResponse { Item = Project(row, r.ProjectionExpression, r.ExpressionAttributeNames), IsItemSet = row.Count > 0 };
        }

        // DynamoDB reads each item of a batch on its own, so others can write in between
        private async Task<BatchGetItemResponse> BatchGetAsync(BatchGetItemRequest r)
        {
            var response = new BatchGetItemResponse { Responses = r.RequestItems.ToDictionary(t => t.Key, _ => new List<Dictionary<string, AttributeValue>>()), UnprocessedKeys = [] };
            foreach (var (table, items) in r.RequestItems)
            {
                KeysAndAttributes With(List<Dictionary<string, AttributeValue>> keys) => new()
                {
                    Keys = keys,
                    ConsistentRead = items.ConsistentRead,
                    ProjectionExpression = items.ProjectionExpression,
                    ExpressionAttributeNames = items.ExpressionAttributeNames,
                };
                var unprocessed = new List<Dictionary<string, AttributeValue>>();
                foreach (var key in items.Keys)
                {
                    var one = new BatchGetItemRequest { RequestItems = new() { [table] = With([key]) } };
                    if (_isUnprocessed?.Invoke(one) == true)
                    {
                        unprocessed.Add(key);
                    }
                    else
                    {
                        response.Responses[table].InsertRange(0, (await RunAsync(one, () => BatchGet(one))).Responses[table]);
                    }
                }

                if (unprocessed.Count > 0)
                {
                    response.UnprocessedKeys.Add(table, With(unprocessed));
                }
            }

            return response;
        }

        // DynamoDB does not return items in the order requested, and leaves out those that do not exist
        private BatchGetItemResponse BatchGet(BatchGetItemRequest r)
        {
            return new BatchGetItemResponse
            {
                Responses = r.RequestItems.ToDictionary(
                    t => t.Key,
                    t => t.Value.Keys
                        .Select(k => _tables.Read(t.Key, k))
                        .Where(row => row.Count > 0)
                        .Select(row => Project(row, t.Value.ProjectionExpression, t.Value.ExpressionAttributeNames))
                        .Reverse()
                        .ToList()),
                UnprocessedKeys = [],
            };
        }

        private static Dictionary<string, AttributeValue> Project(
            Dictionary<string, AttributeValue> row, string? projection, Dictionary<string, string>? names)
        {
            if (string.IsNullOrWhiteSpace(projection))
            {
                return row;
            }

            var attributes = projection.Split(',').Select(a => Name(a.Trim(), names ?? [])).ToHashSet();
            return row.Where(a => attributes.Contains(a.Key)).ToDictionary(a => a.Key, a => a.Value);
        }

        private PutItemResponse Put(PutItemRequest r)
        {
            var result = WriteOne(PutWrite(r.TableName, r.Item, r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)
                with
            { ReturnsFailedRow = IsAllOld(r.ReturnValuesOnConditionCheckFailure) });
            return new PutItemResponse { Attributes = Returned(r.ReturnValues, result) };
        }

        private UpdateItemResponse Update(UpdateItemRequest r)
        {
            var result = WriteOne(UpdateWrite(r.TableName, r.Key, r.UpdateExpression, r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues)
                with
            { ReturnsFailedRow = IsAllOld(r.ReturnValuesOnConditionCheckFailure) });
            return new UpdateItemResponse { Attributes = Returned(r.ReturnValues, result) };
        }

        private DeleteItemResponse Delete(DeleteItemRequest r)
        {
            CheckNames(r.ExpressionAttributeNames, r.ExpressionAttributeValues, r.ConditionExpression);
            var result = WriteOne(new RowWrite(
                r.TableName,
                r.Key,
                row => (r.Expected ?? []).All(e => AreEqual(row.GetValueOrDefault(e.Key), e.Value.Value))
                    && Condition(row, r.ConditionExpression, r.ExpressionAttributeNames, r.ExpressionAttributeValues),
                _ => null,
                IsAllOld(r.ReturnValuesOnConditionCheckFailure)));
            return new DeleteItemResponse { Attributes = Returned(r.ReturnValues, result) };
        }

        private static Dictionary<string, AttributeValue> Returned(ReturnValue? returnValues, RowResult result)
        {
            return returnValues?.Value switch
            {
                null or "NONE" => [],
                "ALL_OLD" => result.Old,
                "ALL_NEW" => result.New,
                _ => throw new NotSupportedException(returnValues.Value),
            };
        }

        private ScanResponse Scan(ScanRequest r)
        {
            var keyName = _tables.KeyNamesByTable[r.TableName];
            var after = r.ExclusiveStartKey?.GetValueOrDefault(keyName)?.S;
            var rows = _tables
                .ReadAll(r.TableName)
                .OrderBy(row => row[keyName].S, StringComparer.Ordinal)
                .Where(row => after == null || string.CompareOrdinal(row[keyName].S, after) > 0)
                .ToList();
            var page = r.IsLimitSet ? rows.Take(r.Limit).ToList() : rows;
            return new ScanResponse
            {
                LastEvaluatedKey = r.IsLimitSet && page.Count == r.Limit ? _tables.KeyOf(r.TableName, page[^1]) : [],
                Items = page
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
                    .Select(i =>
                    {
                        CheckNames(i.Get.ExpressionAttributeNames, null, i.Get.ProjectionExpression);
                        return new ItemResponse
                        {
                            Item = Project(_tables.Read(i.Get.TableName, i.Get.Key), i.Get.ProjectionExpression, i.Get.ExpressionAttributeNames)
                        };
                    })
                    .ToList()
            };
        }

        private TransactWriteItemsResponse TransactWrite(TransactWriteItemsRequest r)
        {
            if (r.TransactItems.Count is 0 or > 100)
            {
                throw ValidationException("Member must have length between 1 and 100");
            }

            var writes = r.TransactItems.Select(ToRowWrite).ToList();
            if (writes.DistinctBy(w => (w.Table, w.Key[_tables.KeyNamesByTable[w.Table]].S)).Count() < writes.Count)
            {
                throw ValidationException("Transaction request cannot include multiple operations on one item");
            }

            var results = _tables.Write(writes);
            if (results.Any(f => f.Error != null))
            {
                throw new TransactionCanceledException("Transaction cancelled")
                {
                    CancellationReasons = results
                        .Zip(writes, (result, write) => new CancellationReason
                        {
                            Code = result.Error switch
                            {
                                null => "None",
                                InMemoryTables.ConditionalCheckFailed => InMemoryTables.ConditionalCheckFailed,
                                _ => "ValidationError",
                            },
                            Message = result.Error,
                            // Only returned if asked for
                            Item = result.Error == InMemoryTables.ConditionalCheckFailed && write.ReturnsFailedRow ? result.Old : [],
                        })
                        .ToList()
                };
            }

            return new TransactWriteItemsResponse();
        }

        private RowWrite ToRowWrite(TransactWriteItem i)
        {
            if (i.Put != null)
            {
                return PutWrite(i.Put.TableName, i.Put.Item, i.Put.ConditionExpression, i.Put.ExpressionAttributeNames, i.Put.ExpressionAttributeValues)
                    with
                { ReturnsFailedRow = IsAllOld(i.Put.ReturnValuesOnConditionCheckFailure) };
            }

            if (i.Update != null)
            {
                return UpdateWrite(i.Update.TableName, i.Update.Key, i.Update.UpdateExpression, i.Update.ConditionExpression, i.Update.ExpressionAttributeNames, i.Update.ExpressionAttributeValues)
                    with
                { ReturnsFailedRow = IsAllOld(i.Update.ReturnValuesOnConditionCheckFailure) };
            }

            if (i.Delete != null)
            {
                CheckNames(i.Delete.ExpressionAttributeNames, i.Delete.ExpressionAttributeValues, i.Delete.ConditionExpression);
                return new RowWrite(
                    i.Delete.TableName,
                    i.Delete.Key,
                    row => Condition(row, i.Delete.ConditionExpression, i.Delete.ExpressionAttributeNames, i.Delete.ExpressionAttributeValues),
                    _ => null,
                    IsAllOld(i.Delete.ReturnValuesOnConditionCheckFailure));
            }

            CheckNames(i.ConditionCheck.ExpressionAttributeNames, i.ConditionCheck.ExpressionAttributeValues, i.ConditionCheck.ConditionExpression);
            return new RowWrite(
                i.ConditionCheck.TableName,
                i.ConditionCheck.Key,
                row => Condition(row, i.ConditionCheck.ConditionExpression, i.ConditionCheck.ExpressionAttributeNames, i.ConditionCheck.ExpressionAttributeValues),
                null,
                IsAllOld(i.ConditionCheck.ReturnValuesOnConditionCheckFailure));
        }

        private static bool IsAllOld(ReturnValuesOnConditionCheckFailure? value)
        {
            return value == ReturnValuesOnConditionCheckFailure.ALL_OLD;
        }

        // Some of the words that DynamoDB does not allow as names in expressions
        private static readonly HashSet<string> ReservedWords = new(StringComparer.OrdinalIgnoreCase)
        {
            "data", "date", "hash", "index", "key", "name", "names", "order", "other", "owner", "range", "role", "state", "status",
            "text", "time", "timestamp", "ttl", "type", "user", "uuid", "value", "values", "year",
        };

        // Every name and value must be used, and every one used must be given
        private static void CheckNames(
            Dictionary<string, string>? names, Dictionary<string, AttributeValue>? values, params string?[] expressions)
        {
            var used = expressions
                .SelectMany(e => Regex.Matches(e ?? string.Empty, @"[#:]\w+").Select(m => m.Value))
                .ToHashSet();
            var reserved = expressions
                .SelectMany(e => Regex.Matches(e ?? string.Empty, @"(?<![#:\w])[A-Za-z]\w*").Select(m => m.Value))
                .FirstOrDefault(ReservedWords.Contains);
            if (reserved != null)
            {
                throw ValidationException($"Attribute name is a reserved keyword; reserved keyword: {reserved}");
            }

            var given = (names ?? []).Keys.Concat((values ?? []).Keys).ToHashSet();
            if (!used.SetEquals(given))
            {
                used.SymmetricExceptWith(given);
                throw ValidationException($"Names or values that are unused or not defined: {string.Join(", ", used)}");
            }
        }

        private RowWrite PutWrite(
            string table,
            Dictionary<string, AttributeValue> item,
            string? condition,
            Dictionary<string, string>? names,
            Dictionary<string, AttributeValue>? values)
        {
            CheckNames(names, values, condition);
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
            CheckNames(names, values, update, condition);
            return new RowWrite(
                table,
                key,
                row => Condition(row, condition, names, values),
                row => ApplyUpdate(row, update, names ?? [], values ?? []));
        }

        private RowResult WriteOne(RowWrite write)
        {
            var result = _tables.Write([write])[0];
            return result.Error switch
            {
                null => result,
                InMemoryTables.ConditionalCheckFailed => throw new ConditionalCheckFailedException("The conditional request failed")
                {
                    Item = write.ReturnsFailedRow ? result.Old : []
                },
                _ => throw ValidationException(result.Error),
            };
        }

        private static Dictionary<string, AttributeValue> ApplyUpdate(
            Dictionary<string, AttributeValue> row,
            string expression,
            Dictionary<string, string> names,
            Dictionary<string, AttributeValue> values)
        {
            var clauses = Regex.Split(expression.Trim(), @"(?<![#:\w])(SET|REMOVE|ADD)(?!\w)", RegexOptions.IgnoreCase).Select(c => c.Trim()).Where(c => c.Length > 0).ToList();
            for (var i = 0; i < clauses.Count; i += 2)
            {
                foreach (var part in clauses[i + 1].Split(',').Select(p => p.Trim()))
                {
                    switch (clauses[i].ToUpperInvariant())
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
                            if (values[operands[1]].N is { } number)
                            {
                                var sum = decimal.Parse(row.GetValueOrDefault(name)?.N ?? "0", CultureInfo.InvariantCulture)
                                    + decimal.Parse(number, CultureInfo.InvariantCulture);
                                row[name] = new AttributeValue { N = sum.ToString(CultureInfo.InvariantCulture) };
                                break;
                            }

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
            return (b.S, b.N) == (null, null)
                ? throw new NotSupportedException("Only strings and numbers can be compared")
                : a != null && a.S == b.S && a.N == b.N;
        }
    }
}
