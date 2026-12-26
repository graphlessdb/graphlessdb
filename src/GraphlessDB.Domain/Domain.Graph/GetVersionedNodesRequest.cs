using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetVersionedNodesRequest(ImmutableList<VersionedNodeKey> Keys, bool ConsistentRead);
}
