using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record Connection<TEdge, TNode>(ImmutableList<TEdge> Edges, PageInfo PageInfo)
        where TEdge : IRelayEdge<TNode>
    {
        public static readonly Connection<TEdge, TNode> Empty = new([], PageInfo.Empty);
    }
}
