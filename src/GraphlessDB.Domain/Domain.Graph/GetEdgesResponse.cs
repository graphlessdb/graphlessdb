using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetEdgesResponse(ImmutableList<RelayEdge<IEdge>> Edges);
}
