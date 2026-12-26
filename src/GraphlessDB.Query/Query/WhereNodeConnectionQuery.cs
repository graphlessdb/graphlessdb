using System;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record WhereNodeConnectionQuery(
        Func<WhereRelayNodeContext<IGraph, INode>, Task<bool>> Predicate,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
