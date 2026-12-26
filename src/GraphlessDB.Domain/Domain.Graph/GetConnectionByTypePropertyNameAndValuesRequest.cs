using System.Collections.Immutable;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetConnectionByTypePropertyNameAndValuesRequest(
        string TypeName,
        string PropertyName,
        PropertyOperator PropertyOperator,
        ImmutableList<string> PropertyValues,
        bool OrderDesc,
        ConnectionArguments ConnectionArguments,
        bool ConsistentRead);
}
