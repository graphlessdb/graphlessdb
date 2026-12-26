using System.Collections.Immutable;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services
{
    internal sealed record QueryBatch<T>(ImmutableList<RelayEdge<T>> Items, bool IsMoreKnown = false);
}
