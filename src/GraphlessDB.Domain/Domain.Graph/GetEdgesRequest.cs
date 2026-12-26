using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetEdgesRequest(ImmutableList<EdgeKey> Keys, bool ConsistentRead);
}
