using System;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record WhereEdgeConnectionQuery(
        Func<WhereRelayEdgeContext<IGraph, IEdge, INode, INode>, Task<bool>> Predicate,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
