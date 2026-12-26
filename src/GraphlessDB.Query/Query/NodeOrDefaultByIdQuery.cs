namespace GraphlessDB.Query
{
    public sealed record NodeOrDefaultByIdQuery(string Id, bool ConsistentRead, string? Tag) : GraphQuery;
}
