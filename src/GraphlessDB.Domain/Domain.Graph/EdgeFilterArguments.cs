

using GraphlessDB.Storage;


namespace GraphlessDB.Domain.Graph
{
    public sealed record EdgeFilterArguments(string PropertyName, PropertyOperator PropertyOperator, string PropertyValue);
}
