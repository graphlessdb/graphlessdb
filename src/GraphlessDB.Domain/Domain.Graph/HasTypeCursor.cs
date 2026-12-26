using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record HasTypeCursor(string Subject, string Partition, ImmutableList<HasTypeCursorQueryCursor> QueryCursors);
}
