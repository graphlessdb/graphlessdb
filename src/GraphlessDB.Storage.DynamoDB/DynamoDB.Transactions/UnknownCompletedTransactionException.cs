using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class UnknownCompletedTransactionException(string id, string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
        public string Id { get; } = id;
    }
}
