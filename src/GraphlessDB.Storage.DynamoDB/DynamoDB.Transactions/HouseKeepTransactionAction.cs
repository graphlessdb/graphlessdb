namespace GraphlessDB.DynamoDB.Transactions
{
    public enum HouseKeepTransactionAction
    {
        None = 0,
        Removed = 1,
        RolledBack = 2,
        Committed = 3,
    }
}
