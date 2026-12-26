using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record TryGetEdgesResponse(ImmutableList<RelayEdge<IEdge>?> Edges);
}
