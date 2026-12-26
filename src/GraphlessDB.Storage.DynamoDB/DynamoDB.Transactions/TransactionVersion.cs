namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record TransactionVersion(string Id, int Version)
    {
        public TransactionId GetId()
        {
            return new TransactionId(Id);
        }
    }
}
