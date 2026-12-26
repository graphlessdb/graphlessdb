using System.Collections;
using System.Collections.Immutable;

namespace GraphlessDB.Collections
{
    public sealed record ImmutableNodeList<TNode, TKey>(
        ImmutableDictionary<TKey, TNode> ByKey) : IStructuralEquatable
        where TKey : notnull
    {
        public static readonly ImmutableNodeList<TNode, TKey> Empty = new(
            []);

        public bool Equals(object? other, IEqualityComparer comparer)
        {
            return other switch
            {
                ImmutableNodeList<TNode, TKey> otherNodeList => comparer.Equals(ByKey, otherNodeList.ByKey),
                _ => false,
            };
        }

        public int GetHashCode(IEqualityComparer comparer)
        {
            return comparer.GetHashCode(ByKey);
        }

        public bool Equals(ImmutableNodeList<TNode, TKey>? other)
        {
            return Equals(other, ImmutableStructuralEqualityComparer.Default);
        }

        public override int GetHashCode()
        {
            return GetHashCode(ImmutableStructuralEqualityComparer.Default);
        }
    }
}
