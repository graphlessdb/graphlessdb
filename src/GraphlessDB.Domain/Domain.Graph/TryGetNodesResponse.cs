using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record TryGetNodesResponse(ImmutableList<RelayEdge<INode>?> Nodes);
}
