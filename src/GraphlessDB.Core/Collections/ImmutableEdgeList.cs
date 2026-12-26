using System;
using System.Collections.Immutable;
using System.Linq;

namespace GraphlessDB.Collections
{
    public static class ImmutableEdgeList
    {
        internal static ImmutableEdgeList<TEdge, TKey> Create<TEdge, TKey>(ImmutableList<TEdge> edges, Func<TEdge, TKey> edgeInKeySelector, Func<TEdge, TKey> edgeOutKeySelector) where TKey : notnull
        {
            return new ImmutableEdgeList<TEdge, TKey>(
                edges.GroupBy(k => edgeInKeySelector(k)).ToImmutableDictionary(k => k.Key, v => v.ToImmutableList()),
                edges.GroupBy(k => edgeOutKeySelector(k)).ToImmutableDictionary(k => k.Key, v => v.ToImmutableList()));
        }
    }
}
