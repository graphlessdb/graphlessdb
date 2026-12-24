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
    public sealed record RDFTripleKey(string Subject, string Predicate) : IComparable<RDFTripleKey>
    {
        public int CompareTo(RDFTripleKey? other)
        {
            // By the bytes of their UTF-8, as the stores sort them
            var subject = Utf8Text.Comparer.Compare(Subject, other?.Subject);
            if (subject != 0)
            {
                return subject;
            }

            return Utf8Text.Comparer.Compare(Predicate, other?.Predicate);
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
