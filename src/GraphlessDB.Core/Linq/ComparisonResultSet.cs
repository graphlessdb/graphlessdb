using System.Collections.Immutable;

namespace GraphlessDB.Linq
{
    public sealed record ComparisonResultSet<T>(ImmutableList<T> Match, ImmutableList<T> OnlyIn1, ImmutableList<T> OnlyIn2);
}
