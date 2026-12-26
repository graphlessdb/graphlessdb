namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record ItemLockStatus(ItemKey Key, bool Exists, TransactionId? LockedBy);
}
