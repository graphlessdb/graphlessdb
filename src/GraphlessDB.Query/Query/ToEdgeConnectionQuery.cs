

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public abstract record ToEdgeConnectionQuery(
        string? EdgeTypeName,
        IEdgeFilter? Filter,
        IEdgeOrder? Order,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
