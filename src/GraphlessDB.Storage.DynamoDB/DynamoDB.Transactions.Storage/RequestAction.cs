namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public enum RequestAction
    {
        Get = 0,
        Put = 1,
        Update = 2,
        Delete = 3,
        ConditionCheck = 4,
    }
}
