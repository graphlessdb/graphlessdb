namespace GraphlessDB.Query
{
    public record EdgeOrDefaultByIdQuery(
        string EdgeTypeName,
        string InId,
        string OutId,
        bool ConsistentRead,
        string? Tag) : GraphQuery;
}
