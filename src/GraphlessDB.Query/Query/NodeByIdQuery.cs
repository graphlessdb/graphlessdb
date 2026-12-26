namespace GraphlessDB.Query
{
    public record NodeByIdQuery(string Id, bool ConsistentRead, string? Tag) : GraphQuery;
}
