using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record PutRequest(
        MutationId MutationId,
        ImmutableList<IEntity> PutEntities,
        ImmutableList<INode> AllEdgesCheckForNodes,
        ImmutableList<EdgeByPropCheck> EdgeByPropChecks,
        ImmutableList<string> NoEdgeChecksForNodeIds,
        bool WithoutNodeEdgeChecks);
}
