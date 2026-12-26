using System;
using GraphlessDB.Text;
using TextDecisions = GraphlessDB.Verified.TextDecision.__default;

namespace GraphlessDB.Storage
{
    public sealed record RDFTripleKeyWithPartition(
        string Subject, string Predicate, string Partition) : IComparable<RDFTripleKeyWithPartition>
    {
        public int CompareTo(RDFTripleKeyWithPartition? other)
        {
            return TextDecisions.CompareInTurn(
                Utf8Text.Comparer.Compare(Subject, other?.Subject),
                Utf8Text.Comparer.Compare(Predicate, other?.Predicate),
                Utf8Text.Comparer.Compare(Partition, other?.Partition));
        }

        public static bool operator <(RDFTripleKeyWithPartition left, RDFTripleKeyWithPartition right)
        {
            return left.CompareTo(right) < 0;
        }

        public static bool operator >(RDFTripleKeyWithPartition left, RDFTripleKeyWithPartition right)
        {
            return left.CompareTo(right) > 0;
        }

        public static bool operator <=(RDFTripleKeyWithPartition left, RDFTripleKeyWithPartition right)
        {
            return left.CompareTo(right) <= 0;
        }

        public static bool operator >=(RDFTripleKeyWithPartition left, RDFTripleKeyWithPartition right)
        {
            return left.CompareTo(right) >= 0;
        }
    }
}
