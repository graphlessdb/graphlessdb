using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record TryGetNodesRequest(ImmutableList<string> Ids, bool ConsistentRead);
}
