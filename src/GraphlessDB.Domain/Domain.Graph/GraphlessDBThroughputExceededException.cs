using System;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed class GraphlessDBThroughputExceededException(string? message = null, Exception? innerException = null)
        : GraphlessDBException(message, innerException);
}
