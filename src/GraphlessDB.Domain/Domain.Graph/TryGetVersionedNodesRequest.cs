using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record TryGetVersionedNodesRequest(ImmutableList<VersionedNodeKey> Keys, bool ConsistentRead);
}
