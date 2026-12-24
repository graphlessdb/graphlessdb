/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using GraphlessDB.Text;

namespace GraphlessDB.Storage
{
    public sealed record RDFTripleKeyWithPartition(
        string Subject, string Predicate, string Partition) : IComparable<RDFTripleKeyWithPartition>
    {
        public int CompareTo(RDFTripleKeyWithPartition? other)
        {
            // By the bytes of their UTF-8, as the stores sort them
            var subject = Utf8Text.Comparer.Compare(Subject, other?.Subject);
            if (subject != 0)
            {
                return subject;
            }

            var predicate = Utf8Text.Comparer.Compare(Predicate, other?.Predicate);
            if (predicate != 0)
            {
                return predicate;
            }

            return Utf8Text.Comparer.Compare(Partition, other?.Partition);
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
