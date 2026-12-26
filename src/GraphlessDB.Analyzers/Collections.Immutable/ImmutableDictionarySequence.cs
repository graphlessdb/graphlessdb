using System.Collections.Immutable;
using System.Linq;

namespace GraphlessDB.Collections.Immutable
{
    public sealed class ImmutableDictionarySequence<TKey, TValue>(ImmutableDictionary<TKey, TValue> items)
        where TKey : notnull
    {
        public ImmutableDictionary<TKey, TValue> Items { get; } = items;

        public override int GetHashCode()
        {
            unchecked
            {
                return Items.Aggregate(0, (agg, curr) => agg + ((curr.Key.GetHashCode() * 397) ^ (curr.Value?.GetHashCode() ?? 0)));
            }
        }

        public override bool Equals(object? obj)
        {
            if (obj is ImmutableDictionarySequence<TKey, TValue> second)
            {
                return Items.Count == second.Items.Count &&
                    Items.All(kv => second.Items.TryGetValue(kv.Key, out var value) && Equals(kv.Value, value));
            }

            return false;
        }
    }
}
