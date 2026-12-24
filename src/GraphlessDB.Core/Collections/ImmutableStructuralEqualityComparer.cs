/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections;
using System.Linq;

namespace GraphlessDB.Collections
{
    public sealed class ImmutableStructuralEqualityComparer : IEqualityComparer
    {
        public static readonly ImmutableStructuralEqualityComparer Default = new();

        public new bool Equals(object? x, object? y)
        {
            return x switch
            {
                IDictionary dic => Equals(dic, y as IDictionary),
                IList list => Equals(list, y as IList),
                IStructuralEquatable structure => structure.Equals(y, this),
                _ => StructuralComparisons.StructuralEqualityComparer.Equals(x, y),
            };
        }

        public int GetHashCode(object obj)
        {
            return obj switch
            {
                IDictionary dic => GetHashCode(dic),
                IList list => GetHashCode(list),
                IStructuralEquatable structure => structure.GetHashCode(this),
                _ => StructuralComparisons.StructuralEqualityComparer.GetHashCode(obj),
            };
        }

        private bool Equals(IList? x, IList? y)
        {
            if (x == null && y == null)
            {
                return true;
            }

            if (x == null || y == null)
            {
                return false;
            }

            if (x.Count != y.Count)
            {
                return false;
            }

            for (var i = 0; i < x.Count; i++)
            {
                if (!Equals(x[i], y[i]))
                {
                    return false;
                }
            }

            return true;
        }

        private bool Equals(IDictionary? x, IDictionary? y)
        {
            if (x == null && y == null)
            {
                return true;
            }

            if (x == null || y == null)
            {
                return false;
            }

            if (x.Count != y.Count)
            {
                return false;
            }

            foreach (DictionaryEntry entry in x)
            {
                if (!y.Contains(entry.Key) || !Equals(entry.Value, y[entry.Key]))
                {
                    return false;
                }
            }

            return true;
        }

        private int GetHashCode(IList obj)
        {
            return obj.Cast<object>().Aggregate(0, (acc, cur) =>
            {
                if (cur != null)
                {
                    acc ^= GetHashCode(cur);
                }

                return acc;
            });
        }

        private int GetHashCode(IDictionary obj)
        {
            // Equal dictionaries can have their entries in a different order
            var hashCode = 0;
            foreach (DictionaryEntry entry in obj)
            {
                hashCode ^= HashCode.Combine(
                    GetHashCode(entry.Key),
                    entry.Value != null ? GetHashCode(entry.Value) : 0);
            }

            return hashCode;
        }
    }
}
