using System.Collections.Immutable;

namespace GraphlessDB.Query
{
    public sealed record NodeFilter(
        ImmutableList<ValueFilterItem> ValueFilterItems,
        ImmutableList<EdgeFilter> EdgeFilterItems)
    {
        public static readonly NodeFilter Empty = new([], []);
    }
}
