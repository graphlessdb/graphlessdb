namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record LockedItemRequestAction(ItemKey Key, int RequestId, RequestAction RequestAction);
}
