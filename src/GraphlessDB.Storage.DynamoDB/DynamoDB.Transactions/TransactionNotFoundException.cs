using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class TransactionNotFoundException(string id) : Exception
    {
        public string Id { get; } = id;
    }
}
