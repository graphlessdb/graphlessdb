using System;
using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public class EdgesNotFoundException(ImmutableList<EdgeKey> edgeKeys, string? message = null, Exception? innerException = null) : Exception(message, innerException)
    {
        public EdgesNotFoundException() : this([])
        {
        }

        public ImmutableList<EdgeKey> EdgeKeys { get; } = edgeKeys;
    }
}
