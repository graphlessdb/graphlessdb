using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record TryGetEdgesRequest(ImmutableList<EdgeKey> Keys, bool ConsistentRead);
}
