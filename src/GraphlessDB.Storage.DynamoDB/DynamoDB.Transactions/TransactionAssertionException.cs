using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class TransactionAssertionException(string id, string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
        public string Id { get; } = id;

        public static void TxAssert(bool assertion, string transactionId, string message)
        {
            if (!assertion)
            {
                throw new TransactionAssertionException(transactionId, message);
            }
        }
    }
}
