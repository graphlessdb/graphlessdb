using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using System.Threading;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.Verification.Tests
{
    internal sealed class InMemoryTables(
        ImmutableDictionary<string, string> keyNamesByTable,
        ImmutableDictionary<string, string>? indexKeyNamesByTable = null)
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<(string Table, string Key), Dictionary<string, AttributeValue>> _rows = [];

        public ImmutableDictionary<string, string> KeyNamesByTable { get; } = keyNamesByTable;

        public ImmutableDictionary<string, string> IndexKeyNamesByTable { get; } = indexKeyNamesByTable ?? [];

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
                return [.. _rows.Where(r => r.Key.Table == table).Select(r => Clone(r.Value))];
            }
        }

        public T RunAlone<T>(Func<T> request)
        {
            lock (_lock)
            {
                return request();
            }
        }

        public List<RowResult> Write(List<RowWrite> writes)
        {
            lock (_lock)
            {
                var results = writes
                    .ConvertAll(w =>
                    {
                        var row = _rows.GetValueOrDefault(RowKey(w.Table, w.Key)) ?? [];
                        if (!w.Condition(Clone(row)))
                        {
                            return new RowResult(ConditionalCheckFailed, null, Clone(row), []);
                        }

                        var updated = w.Update == null ? row : w.Update(Clone(row.Count == 0 ? w.Key : row));
                        return new RowResult(Validate(w.Table, updated), updated == null ? null : Clone(updated), Clone(row), Clone(updated ?? []));
                    });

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
}
