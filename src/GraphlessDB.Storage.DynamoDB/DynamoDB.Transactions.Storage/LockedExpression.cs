using System.Collections.Generic;
using System.Linq;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    internal sealed record LockedExpression(
        string Condition,
        Dictionary<string, string> Names,
        Dictionary<string, AttributeValue> Values)
    {
        private const string TransactionIdName = "#_TxId";
        private const string TransactionIdValue = ":_TxId";
        private const string AppliedName = "#_TxA";
        private const string AppliedValue = ":_TxA";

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

            var keyNames = state.Key.Key.Items.Select(k => k.Key).ToHashSet();
            var hidden = Verified.ExpressionDecision.__default.Hide(
                state.IsTransient,
                ToDafny(theirs),
                ToDafny(update ?? string.Empty),
                ToDafny(keyNames),
                ToDafny(allNames.Where(n => keyNames.Contains(n.Value)).Select(n => n.Key)),
                ToDafny(MissingName));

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

        public string AddApplied(string? update)
        {
            Values.Add(AppliedValue, new AttributeValue(TransactionConstants.BooleanTrueAttrVal));
            return Verified.ExpressionDecision.__default
                .AddAssignment(ToDafny(update?.Trim() ?? string.Empty), ToDafny($"{AppliedName} = {AppliedValue}"))
                .ToVerbatimString(false);
        }

        public static LockedExpression AlreadyApplied(TransactionId id)
        {
            return new LockedExpression(
                $"{TransactionIdName} = {TransactionIdValue} AND attribute_exists({AppliedName})",
                new() { [TransactionIdName] = ItemAttributeName.TXID.Value, [AppliedName] = ItemAttributeName.APPLIED.Value },
                new() { [TransactionIdValue] = new AttributeValue(id.Id) });
        }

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
