using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record HasPropCursor(string Subject, string PropertyValue, string Partition, ImmutableList<HasPropCursorQueryCursor> QueryCursors);
}
