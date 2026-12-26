using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public sealed record GetTransactionIdsRequest(ImmutableList<string> Ids);
}
