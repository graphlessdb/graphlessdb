/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Generic;
using System.Linq;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    /// <summary>
    /// The caller's condition for an item, changed to be evaluated once the transaction has locked it. It holds only if
    /// the lock is still ours and the item has not been written, and it sees the item as it was before it was locked.
    /// The changes are made by src/Verification/ExpressionDecision.dfy, from which the C# is generated.
    /// </summary>
    internal sealed record LockedExpression(
        string Condition,
        Dictionary<string, string> Names,
        Dictionary<string, AttributeValue> Values)
    {
        private const string TransactionIdName = "#_TxId";
        private const string TransactionIdValue = ":_TxId";
        private const string AppliedName = "#_TxA";
        private const string AppliedValue = ":_TxA";

        // An attribute that no item has
        private const string MissingName = "#_TxMissing";
        private const string Missing = "_TxMissing";

        public static LockedExpression Create(
            ItemTransactionState state,
            TransactionId id,
            string? condition,
            Dictionary<string, string>? names,
            Dictionary<string, AttributeValue>? values,
            string? update = null)
        {
            var allNames = new Dictionary<string, string>(names ?? []);
            var theirs = condition?.Trim() ?? string.Empty;

            // If the item does not exist, the row that locks it still has its key, which the condition must not see
            var keyNames = state.Key.Key.Items.Select(k => k.Key).ToHashSet();
            var hidden = Verified.ExpressionDecision.__default.Hide(
                state.IsTransient,
                ToDafny(theirs),
                ToDafny(update ?? string.Empty),
                ToDafny(keyNames),
                ToDafny(allNames.Where(n => keyNames.Contains(n.Value)).Select(n => n.Key)),
                ToDafny(MissingName));

            // DynamoDB rejects names that are not used
            foreach (var placeholder in hidden.dtor_unused)
            {
                allNames.Remove(placeholder.ToVerbatimString(false));
            }

            if (hidden.dtor_mentionsMissing)
            {
                allNames.Add(MissingName, Missing);
            }

            allNames.Add(TransactionIdName, ItemAttributeName.TXID.Value);
            allNames.Add(AppliedName, ItemAttributeName.APPLIED.Value);

            var allValues = (values ?? []).ToDictionary(v => v.Key, v => Copy(v.Value));
            allValues.Add(TransactionIdValue, new AttributeValue(id.Id));

            var ours = $"{TransactionIdName} = {TransactionIdValue} AND attribute_not_exists({AppliedName})";
            var both = Verified.ExpressionDecision.__default.Both(ToDafny(ours), hidden.dtor_condition).ToVerbatimString(false);
            return new LockedExpression(both, allNames, allValues);
        }

        /// <summary>
        /// Marks the item as applied in the same write. The name is already defined by <see cref="Create"/>.
        /// </summary>
        public string AddApplied(string? update)
        {
            Values.Add(AppliedValue, new AttributeValue(TransactionConstants.BooleanTrueAttrVal));
            return Verified.ExpressionDecision.__default
                .AddAssignment(ToDafny(update?.Trim() ?? string.Empty), ToDafny($"{AppliedName} = {AppliedValue}"))
                .ToVerbatimString(false);
        }

        /// <summary>
        /// A condition that holds if the lock is still ours and the item has been written.
        /// </summary>
        public static LockedExpression AlreadyApplied(TransactionId id)
        {
            return new LockedExpression(
                $"{TransactionIdName} = {TransactionIdValue} AND attribute_exists({AppliedName})",
                new() { [TransactionIdName] = ItemAttributeName.TXID.Value, [AppliedName] = ItemAttributeName.APPLIED.Value },
                new() { [TransactionIdValue] = new AttributeValue(id.Id) });
        }

        // Requests may be sent more than once, and sending a stream can move its position
        public static AttributeValue Copy(AttributeValue value)
        {
            return ImmutableAttributeValue.Create(value).ToAttributeValue();
        }

        private static Dafny.ISequence<Dafny.ISequence<Dafny.Rune>> ToDafny(IEnumerable<string> values)
        {
            return Dafny.Sequence<Dafny.ISequence<Dafny.Rune>>.FromElements([.. values.Select(ToDafny)]);
        }

        private static Dafny.ISequence<Dafny.Rune> ToDafny(string value)
        {
            return Dafny.Sequence<Dafny.Rune>.UnicodeFromString(value);
        }
    }
}
