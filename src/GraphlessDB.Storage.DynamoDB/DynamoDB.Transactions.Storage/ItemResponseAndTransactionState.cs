namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record ItemResponseAndTransactionState<T>(T ItemResponse, TransactionStateValue TransactionStateValue);
}
