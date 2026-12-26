using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class TransactionCompletedException : Exception
    {
        public TransactionCompletedException()
        {
        }

        public TransactionCompletedException(string? message, Exception? innerException)
            : base(message, innerException)
        {
        }
    }
}
