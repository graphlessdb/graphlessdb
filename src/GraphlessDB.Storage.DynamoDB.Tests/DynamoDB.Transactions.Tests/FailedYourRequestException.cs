using System;

namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    public class FailedYourRequestException(string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
    }
}
