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
using Projection = GraphlessDB.Verified.ProjectionDecision;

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
        private readonly Dafny.ISequence<Dafny.ISequence<Projection._IStep>> _paths;

        public ItemProjection(string? expression, Dictionary<string, string>? names, IEnumerable<string>? keyNames = null)
        {
            _expression = string.IsNullOrWhiteSpace(expression) ? null : expression;
            _names = names ?? [];
            _paths = Dafny.Sequence<Dafny.ISequence<Projection._IStep>>.FromElements([.. (_expression?.Split(',') ?? []).Select(ToPath)]);

            // DynamoDB rejects an expression which has the same attribute twice
            _addedKeys = _expression == null || keyNames == null
                ? []
                : [.. Projection.__default
                    .Unselected(_paths, Dafny.Sequence<Dafny.ISequence<Dafny.Rune>>.FromElements([.. keyNames.Select(ToDafny)]))
                    .Select(k => k.ToVerbatimString(false))];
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
            return _expression == null
                ? item
                : Projection.__default
                    .SelectAttributes(ToValue(new AttributeValue { M = item, IsMSet = true }), _paths)
                    .ItemEnumerable
                    .ToDictionary(a => a.Car.ToVerbatimString(false), a => FromValue(a.Cdr));
        }

        private static Projection._IValue<AttributeValue> ToValue(AttributeValue value)
        {
            return value switch
            {
                { IsMSet: true } => Projection.Value<AttributeValue>.create_Attributes(
                    Dafny.Map<Dafny.ISequence<Dafny.Rune>, Projection._IValue<AttributeValue>>.FromCollection(
                        [.. value.M.Select(a => new Dafny.Pair<Dafny.ISequence<Dafny.Rune>, Projection._IValue<AttributeValue>>(ToDafny(a.Key), ToValue(a.Value)))])),
                { IsLSet: true } => Projection.Value<AttributeValue>.create_Elements(
                    Dafny.Sequence<Projection._IValue<AttributeValue>>.FromElements([.. value.L.Select(ToValue)])),
                _ => Projection.Value<AttributeValue>.create_Leaf(value),
            };
        }

        private static AttributeValue FromValue(Projection._IValue<AttributeValue> value)
        {
            return value switch
            {
                Projection.Value_Attributes<AttributeValue> => new AttributeValue
                {
                    M = value.dtor_attributes.ItemEnumerable.ToDictionary(a => a.Car.ToVerbatimString(false), a => FromValue(a.Cdr)),
                    IsMSet = true,
                },
                Projection.Value_Elements<AttributeValue> => new AttributeValue { L = [.. value.dtor_elements.Select(FromValue)], IsLSet = true },
                _ => value.dtor_leaf,
            };
        }

        // Converts a path such as Name.#other[2]
        private Dafny.ISequence<Projection._IStep> ToPath(string path)
        {
            var steps = path.Split('.').SelectMany(part =>
            {
                var indexes = part.Split('[', StringSplitOptions.TrimEntries);
                return indexes
                    .Skip(1)
                    .Select(index => Projection.Step.create_Index(int.Parse(index.TrimEnd(']', ' '), CultureInfo.InvariantCulture)))
                    .Prepend(Projection.Step.create_Name(ToDafny(_names.GetValueOrDefault(indexes[0], indexes[0]))));
            });
            return Dafny.Sequence<Projection._IStep>.FromElements([.. steps]);
        }

        private static Dafny.ISequence<Dafny.Rune> ToDafny(string value)
        {
            return Dafny.Sequence<Dafny.Rune>.UnicodeFromString(value);
        }
    }
}
