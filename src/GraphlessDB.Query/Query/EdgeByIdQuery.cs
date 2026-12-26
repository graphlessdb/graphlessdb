namespace GraphlessDB.Query
{
    public record EdgeByIdQuery(
        string EdgeTypeName,
        string InId,
        string OutId,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
