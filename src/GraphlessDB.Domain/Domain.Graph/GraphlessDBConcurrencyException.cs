using System;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public class GraphlessDBConcurrencyException(string? message = null, Exception? innerException = null)
        : GraphlessDBException(message, innerException);
}
