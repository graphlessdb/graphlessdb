using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public record NodeConnectionQuery(
        string Type,
        INodeFilter? Filter,
        INodeOrder? Order,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
