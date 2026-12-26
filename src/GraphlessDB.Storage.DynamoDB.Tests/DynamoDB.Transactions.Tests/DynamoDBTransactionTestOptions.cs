namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    public sealed class DynamoDBTransactionTestOptions
    {
        public DynamoDBTransactionTestOptions()
        {
            TransactionTableName = "TransactionTable";
            ItemImageTableName = "ItemImageTable";
        }

        public string TransactionTableName { get; set; }

        public string ItemImageTableName { get; set; }
    }
}
