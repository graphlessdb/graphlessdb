using System;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed class GraphlessDBIdempotentRequestMismatchException(string? message = null, Exception? innerException = null)
        : GraphlessDBException(message, innerException);
}
