using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class TransactionRolledBackException(string id, string? message = null, Exception? innerException = null) : TransactionCompletedException(message, innerException)
    {
        public string Id { get; } = id;
    }
}
