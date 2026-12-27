namespace GraphlessDB.Query
{
    public sealed record FluentPut(IGraphQueryExecutionService GraphQueryService, PutQuery Query);
}
