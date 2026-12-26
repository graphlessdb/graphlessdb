namespace GraphlessDB.Query
{
    public sealed record NodeVersionByIdQuery(string Id, int Version, bool ConsistentRead, string? Tag) : GraphQuery;
}
