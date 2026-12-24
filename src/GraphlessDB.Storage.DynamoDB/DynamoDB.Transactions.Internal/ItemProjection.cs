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
using System.Linq;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Storage;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    /// <summary>
    /// The attributes to return from a read, as given by a projection expression.
    /// </summary>
    internal sealed class ItemProjection
    {
        private const string KeyPlaceholder = "#_Key";

        private readonly string? _expression;
        private readonly Dictionary<string, string> _names;
        private readonly ImmutableList<string> _addedKeys;
        private readonly Node _root = new();

        public ItemProjection(string? expression, Dictionary<string, string>? names, IEnumerable<string>? keyNames = null)
        {
            _expression = string.IsNullOrWhiteSpace(expression) ? null : expression;
            _names = names ?? [];
            foreach (var path in _expression?.Split(',') ?? [])
            {
                Add(path);
            }

            // DynamoDB rejects an expression which has the same attribute twice
            _addedKeys = _expression == null || keyNames == null
                ? []
                : keyNames.Where(k => !_root.Attributes.ContainsKey(k)).ToImmutableList();
        }

        /// <summary>
        /// The expression to send to DynamoDB, which also asks for the transaction attributes and the item's key.
        /// </summary>
        public string? RequestExpression => _expression == null
            ? null
            : string.Join(", ", ItemAttributeName
                .Values
                .Select(v => $"#{v.Value}")
                .Concat([_expression])
                .Concat(_addedKeys.Select((_, i) => $"{KeyPlaceholder}{i}")));

        public Dictionary<string, string> RequestNames => _expression == null
            ? []
            : _names
                .Concat(ItemAttributeName.Values.Select(k => new KeyValuePair<string, string>($"#{k.Value}", k.Value)))
                .Concat(_addedKeys.Select((k, i) => new KeyValuePair<string, string>($"{KeyPlaceholder}{i}", k)))
                .ToDictionary(k => k.Key, v => v.Value);

        /// <summary>
        /// Removes what was added to the request from an item DynamoDB returned for it.
        /// </summary>
        public Dictionary<string, AttributeValue> RemoveAdded(Dictionary<string, AttributeValue> item)
        {
            return _addedKeys.IsEmpty
                ? item
                : item.Where(a => !_addedKeys.Contains(a.Key)).ToDictionary(k => k.Key, v => v.Value);
        }

        /// <summary>
        /// Does what DynamoDB would do, for an item which did not come from it.
        /// </summary>
        public Dictionary<string, AttributeValue> Apply(Dictionary<string, AttributeValue> item)
        {
            return _expression == null ? item : Apply(item, _root.Attributes);
        }

        private static Dictionary<string, AttributeValue> Apply(
            Dictionary<string, AttributeValue> attributes, Dictionary<string, Node> nodes)
        {
            var result = new Dictionary<string, AttributeValue>();
            foreach (var (name, node) in nodes)
            {
                if (attributes.TryGetValue(name, out var value) && Apply(value, node) is { } projected)
                {
                    result.Add(name, projected);
                }
            }

            return result;
        }

        private static AttributeValue? Apply(AttributeValue value, Node node)
        {
            if (node.Attributes.Count > 0)
            {
                var map = Apply(value.M ?? [], node.Attributes);
                return map.Count > 0 ? new AttributeValue { M = map } : null;
            }

            if (node.Elements.Count > 0)
            {
                var elements = value.L ?? [];
                var list = node
                    .Elements
                    .Where(e => e.Key < elements.Count)
                    .Select(e => Apply(elements[e.Key], e.Value))
                    .OfType<AttributeValue>()
                    .ToList();
                return list.Count > 0 ? new AttributeValue { L = list } : null;
            }

            return value;
        }

        // Adds a path such as Name.#other[2]
        private void Add(string path)
        {
            var node = _root;
            foreach (var part in path.Split('.'))
            {
                var indexes = part.Split('[', StringSplitOptions.TrimEntries);
                var name = _names.GetValueOrDefault(indexes[0], indexes[0]);
                node = GetOrAdd(node.Attributes, name);
                foreach (var index in indexes.Skip(1))
                {
                    node = GetOrAdd(node.Elements, int.Parse(index.TrimEnd(']', ' '), CultureInfo.InvariantCulture));
                }
            }
        }

        private static Node GetOrAdd<TKey>(IDictionary<TKey, Node> nodes, TKey key)
        {
            if (!nodes.TryGetValue(key, out var node))
            {
                node = new Node();
                nodes.Add(key, node);
            }

            return node;
        }

        private sealed class Node
        {
            public Dictionary<string, Node> Attributes { get; } = [];

            public SortedDictionary<int, Node> Elements { get; } = [];
        }
    }
}
