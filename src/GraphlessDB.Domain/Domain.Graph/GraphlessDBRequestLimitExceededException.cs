using System;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed class GraphlessDBRequestLimitExceededException(string? message = null, Exception? innerException = null)
        : GraphlessDBException(message, innerException);
}
