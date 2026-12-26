using System.Threading;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record WhereRelayEdgeContext<TGraph, TEdge, TNodeIn, TNodeOut>(
        FluentGraphQuery<TGraph> Graph,
        FluentEdgeQuery<TGraph, TEdge, TNodeIn, TNodeOut> FluentItem,
        RelayEdge<TEdge> Item,
        bool UseConsistentRead,
        CancellationToken CancellationToken)
        where TGraph : IGraph
        where TEdge : IEdge
        where TNodeIn : INode
        where TNodeOut : INode;
}
