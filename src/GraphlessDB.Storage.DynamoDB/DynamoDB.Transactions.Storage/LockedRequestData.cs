using System.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record LockedRequestData(
        ImmutableList<ItemKey> ItemKeys,
        ImmutableDictionary<ItemKey, ItemRecord> ItemsByKey,
        ImmutableDictionary<ItemKey, ItemTransactionState> ItemTransactionStatesByKey,
        ImmutableDictionary<ItemKey, LockedItemRequestAction> ItemRequestActionsByKey);
}
