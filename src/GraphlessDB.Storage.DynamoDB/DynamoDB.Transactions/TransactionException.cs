using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class TransactionException(string id, string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
        public string TxId { get; } = id;
    }
}
