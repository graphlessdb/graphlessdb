using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetNodesRequest(ImmutableList<string> Ids, bool ConsistentRead);
}
