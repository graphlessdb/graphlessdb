/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;

namespace GraphlessDB.Storage
{
    public sealed record RDFTripleKeyWithPartition(
        string Subject, string Predicate, string Partition) : IComparable<RDFTripleKeyWithPartition>
    {
        public int CompareTo(RDFTripleKeyWithPartition? other)
        {
            // By byte value, as the stores sort them
            var subject = string.CompareOrdinal(Subject, other?.Subject);
            if (subject != 0)
            {
                return subject;
            }

            var predicate = string.CompareOrdinal(Predicate, other?.Predicate);
            if (predicate != 0)
            {
                return predicate;
            }

            return string.CompareOrdinal(Partition, other?.Partition);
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
