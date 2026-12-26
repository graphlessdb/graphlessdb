namespace GraphlessDB.Collections
{
    public sealed record ImmutableTree<TKey, TValue>(
        ImmutableNodeList<TValue, TKey> Nodes,
        ImmutableEdgeList<KeyPair<TKey>, TKey> Edges)
        where TKey : notnull
    {
        public static readonly ImmutableTree<TKey, TValue> Empty = new(
            ImmutableNodeList<TValue, TKey>.Empty,
            ImmutableEdgeList<KeyPair<TKey>, TKey>.Empty);
    }
}
