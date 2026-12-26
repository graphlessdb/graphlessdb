namespace GraphlessDB.Query
{
    public sealed record OutFromEdgeQuery(bool ConsistentRead, string? Tag)
        : FromEdgeQuery(ConsistentRead, Tag);
}
