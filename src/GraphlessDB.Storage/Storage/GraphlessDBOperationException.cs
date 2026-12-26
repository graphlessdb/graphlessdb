using System;

namespace GraphlessDB.Storage
{
    public class GraphlessDBOperationException(string? message = null, Exception? innerException = null) : GraphlessDBException(message, innerException);
}
