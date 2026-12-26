namespace GraphlessDB.Query
{
    public sealed record InFromEdgeQuery(bool ConsistentRead, string? Tag)
        : FromEdgeQuery(ConsistentRead, Tag);
}
