

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public record InAndOutToEdgeConnectionQuery(
        string EdgeTypeName,
        string NodeInAndOutTypeName,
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
