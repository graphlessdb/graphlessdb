using System.Threading;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record WhereNodeContext<TGraph, TNode>(
        FluentGraphQuery<TGraph> Graph,
        FluentNodeQuery<TGraph, TNode> FluentItem,
        TNode Item,
        bool UseConsistentRead,
        CancellationToken CancellationToken)
        where TGraph : IGraph
        where TNode : INode;
}
