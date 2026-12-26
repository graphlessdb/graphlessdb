namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record RecordTuple<T1, T2>(T1 Item1, T2 Item2);
}
