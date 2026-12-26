using System.Collections.Immutable;

namespace GraphlessDB.Collections.Immutable
{
    public static class ImmutableDictionaryExtensions
    {
        public static ImmutableDictionarySequence<TKey, TValue> ToImmutableDictionarySequence<TKey, TValue>(this ImmutableDictionary<TKey, TValue> source)
            where TKey : notnull
        {
            return new ImmutableDictionarySequence<TKey, TValue>(source);
        }
    }
}
