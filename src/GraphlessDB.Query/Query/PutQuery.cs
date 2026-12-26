using System.Collections.Immutable;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public sealed record PutQuery(
        ImmutableList<IEntity> PutEntities,
        ImmutableList<INode> AllEdgesCheckForNodes,
        ImmutableList<EdgeByPropCheck> EdgeByPropChecks,
        ImmutableList<string> NoEdgeChecksForNodeIds,
        bool WithoutNodeEdgeChecks) : GraphQuery
    {
        public static readonly PutQuery Empty = new([], [], [], [], false);
    }
}
