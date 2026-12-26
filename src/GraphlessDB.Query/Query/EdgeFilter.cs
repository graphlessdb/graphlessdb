using System.Collections.Immutable;

namespace GraphlessDB.Query
{
    public sealed record EdgeFilter(
        string EdgeTypeName,
        string NodeInTypeName,
        string NodeOutTypeName,
        INodeFilter? NodeInFilter,
        INodeFilter? NodeOutFilter,
        ImmutableList<ValueFilterItem> ValueFilterItems);
}
