using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public class DuplicateRequestException(string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
    }
}
