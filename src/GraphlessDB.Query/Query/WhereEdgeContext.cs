using System.Threading;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record WhereEdgeContext<TGraph, TEdge, TNodeIn, TNodeOut>(
        FluentGraphQuery<TGraph> Graph,
        FluentEdgeQuery<TGraph, TEdge, TNodeIn, TNodeOut> FluentItem,
        TEdge Item,
        bool UseConsistentRead,
        CancellationToken CancellationToken)
        where TGraph : IGraph
        where TEdge : IEdge
        where TNodeIn : INode
        where TNodeOut : INode;
}
