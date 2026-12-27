using System;

namespace GraphlessDB.DynamoDB
{
    public class FailedYourRequestException(string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
    }
}
