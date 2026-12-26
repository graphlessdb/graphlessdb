

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public sealed record OutToEdgeConnectionQuery(
        string EdgeTypeName,
        string NodeInTypeName,
        string NodeOutTypeName,
        IEdgeFilter? Filter,
        IEdgeOrder? Order,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        bool ConsistentRead,
        string? Tag)
        : ToEdgeConnectionQuery(
            EdgeTypeName,
            Filter,
            Order,
            Page,
            PreFilteredPageSize,
            ConsistentRead,
            Tag);
}
