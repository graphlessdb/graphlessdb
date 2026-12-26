using System;
using GraphlessDB.Text;
using TextDecisions = GraphlessDB.Verified.TextDecision.__default;

namespace GraphlessDB.Storage
{
    public sealed record RDFTripleKey(string Subject, string Predicate) : IComparable<RDFTripleKey>
    {
        public int CompareTo(RDFTripleKey? other)
        {
            return TextDecisions.CompareInTurn(
                Utf8Text.Comparer.Compare(Subject, other?.Subject),
                Utf8Text.Comparer.Compare(Predicate, other?.Predicate),
                0);
        }

        public static bool operator <(RDFTripleKey left, RDFTripleKey right)
        {
            return left.CompareTo(right) < 0;
        }

        public static bool operator >(RDFTripleKey left, RDFTripleKey right)
        {
            return left.CompareTo(right) > 0;
        }

        public static bool operator <=(RDFTripleKey left, RDFTripleKey right)
        {
            return left.CompareTo(right) <= 0;
        }

        public static bool operator >=(RDFTripleKey left, RDFTripleKey right)
        {
            return left.CompareTo(right) >= 0;
        }
    }
}
