namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public interface IRequestRecordSerializer
    {
        byte[] Serialize(RequestRecord value);

        RequestRecord Deserialize(byte[] value);
    }
}
