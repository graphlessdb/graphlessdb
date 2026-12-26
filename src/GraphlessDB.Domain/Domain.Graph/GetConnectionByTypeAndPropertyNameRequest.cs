namespace GraphlessDB.Domain.Graph
{
    public sealed record GetConnectionByTypeAndPropertyNameRequest(
        string TypeName,
        string PropertyName,
        bool OrderDesc,
        ConnectionArguments ConnectionArguments,
        bool ConsistentRead);
}
