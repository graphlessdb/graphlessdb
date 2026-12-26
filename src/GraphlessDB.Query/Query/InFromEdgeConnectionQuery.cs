namespace GraphlessDB.Query
{
    public sealed record InFromEdgeConnectionQuery(
        INodeFilter? Filter,
        bool ConsistentRead,
        string? Tag)
        : FromEdgeConnectionQuery(Filter, ConsistentRead, Tag);
}
