namespace GraphlessDB.Query
{
    public abstract record FromEdgeQuery(
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
