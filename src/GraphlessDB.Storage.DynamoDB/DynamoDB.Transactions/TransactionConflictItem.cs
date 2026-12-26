namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record TransactionConflictItem(
        ItemKey ItemKey,
        ItemRecord ItemRecord,
        TransactionStateValue TransactionStateValue);
}
