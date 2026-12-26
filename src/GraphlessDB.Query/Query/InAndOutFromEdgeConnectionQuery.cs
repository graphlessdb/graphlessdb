namespace GraphlessDB.Query
{
    public record InAndOutFromEdgeConnectionQuery(
        INodeFilter? Filter,
        bool ConsistentRead,
        string? Tag)
    : FromEdgeConnectionQuery(
        Filter,
        ConsistentRead,
        Tag);
}
