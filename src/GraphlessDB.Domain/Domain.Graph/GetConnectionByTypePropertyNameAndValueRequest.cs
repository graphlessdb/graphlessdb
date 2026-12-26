

using GraphlessDB.Storage;


namespace GraphlessDB.Domain.Graph
{
    public sealed record GetConnectionByTypePropertyNameAndValueRequest(
        string TypeName,
        string PropertyName,
        PropertyOperator PropertyOperator,
        string PropertyValue,
        bool OrderDesc,
        ConnectionArguments ConnectionArguments,
        bool ConsistentRead);
}
