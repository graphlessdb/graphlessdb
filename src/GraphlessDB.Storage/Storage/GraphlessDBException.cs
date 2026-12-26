using System;

namespace GraphlessDB.Storage
{
    public class GraphlessDBException(string? message = null, Exception? innerException = null) : Exception(message, innerException);
}
