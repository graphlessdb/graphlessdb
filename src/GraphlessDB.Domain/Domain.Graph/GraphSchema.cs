using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GraphSchema(
        ImmutableList<string> Nodes,
        ImmutableHashSet<string> NodesByType,
        ImmutableList<EdgeSchema> Edges,
        ImmutableDictionary<string, EdgeSchema> EdgesByType
    );
}
