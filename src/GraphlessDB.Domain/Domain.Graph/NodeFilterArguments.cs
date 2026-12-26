using System.Collections.Immutable;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed record NodeFilterArguments(PropertyOperator PropertyOperator, ImmutableList<string> PropertyValues);
}
