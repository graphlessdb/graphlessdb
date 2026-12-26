namespace GraphlessDB.DynamoDB.Transactions
{
    public enum TransactionState
    {
        Active = 0,
        Committing = 1,
        Committed = 2,
        RollingBack = 3,
        RolledBack = 4,
    }
}
