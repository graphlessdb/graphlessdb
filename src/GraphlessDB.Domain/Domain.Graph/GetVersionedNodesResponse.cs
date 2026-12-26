using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetVersionedNodesResponse(ImmutableList<RelayEdge<INode>> Nodes);
}
