namespace GraphlessDB.Domain.Graph
{
    public sealed record GetConnectionByTypeRequest(string TypeName, ConnectionArguments ConnectionArguments, bool ConsistentRead);
}
