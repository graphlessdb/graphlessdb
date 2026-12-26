

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public sealed record OutToAllEdgeConnectionQuery(
        string NodeOutTypeName,
        IEdgeFilter? Filter,
        IEdgeOrder? Order,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        bool ConsistentRead,
        string? Tag)
    : ToEdgeConnectionQuery(
        null,
        Filter,
        Order,
        Page,
        PreFilteredPageSize,
        ConsistentRead,
        Tag);
}
