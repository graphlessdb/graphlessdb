using System.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record ItemRequestDetail(
        ItemKey Key,
        RequestAction RequestAction,
        string? ConditionExpression,
        ImmutableDictionary<string, string> ExpressionAttributeNames,
        ImmutableDictionary<string, ImmutableAttributeValue> ExpressionAttributeValues);
}
