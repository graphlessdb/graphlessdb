using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record TryGetVersionedNodesResponse(ImmutableList<RelayEdge<INode>?> Nodes);
}
