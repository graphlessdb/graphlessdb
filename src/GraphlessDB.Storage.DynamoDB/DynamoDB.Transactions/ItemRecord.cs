using System.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record ItemRecord(ItemKey Key, ImmutableDictionary<string, ImmutableAttributeValue> AttributeValues);
}
