namespace GraphlessDB.Query
{
    public sealed record OutFromEdgeConnectionQuery(
        INodeFilter? Filter,
        bool ConsistentRead,
        string? Tag)
        : FromEdgeConnectionQuery(Filter, ConsistentRead, Tag);
}
