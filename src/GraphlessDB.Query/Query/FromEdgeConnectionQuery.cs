namespace GraphlessDB.Query
{
    public abstract record FromEdgeConnectionQuery(
        INodeFilter? Filter,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
