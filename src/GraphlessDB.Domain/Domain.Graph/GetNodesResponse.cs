using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetNodesResponse(ImmutableList<RelayEdge<INode>> Nodes);
}
