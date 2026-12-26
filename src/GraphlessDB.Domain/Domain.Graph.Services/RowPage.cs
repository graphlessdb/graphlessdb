using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed record RowPage(ImmutableList<Row> Rows, bool HasNextPage);
}
