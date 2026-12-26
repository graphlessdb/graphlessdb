using System.Threading;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record WhereRelayNodeContext<TGraph, TNode>(
        FluentGraphQuery<TGraph> Graph,
        FluentNodeQuery<TGraph, TNode> FluentItem,
        RelayEdge<TNode> Item,
        bool UseConsistentRead,
        CancellationToken CancellationToken)
        where TGraph : IGraph
        where TNode : INode;
}
