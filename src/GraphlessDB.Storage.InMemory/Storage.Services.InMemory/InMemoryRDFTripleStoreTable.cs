/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;

namespace GraphlessDB.Storage.Services.InMemory
{
    // Sorted by byte value, as DynamoDB sorts strings
    internal sealed record InMemoryRDFTripleStoreTable(
        ImmutableDictionary<RDFTripleKey, RDFTriple> Items,
        ImmutableSortedSet<RDFTripleKey> KeysBySubject,
        ImmutableSortedSet<RDFTripleKeyWithPartition> KeysByPartition)
    {
        public static readonly InMemoryRDFTripleStoreTable Empty = new(
            ImmutableDictionary<RDFTripleKey, RDFTriple>.Empty,
            ImmutableSortedSet.Create<RDFTripleKey>(Comparer<RDFTripleKey>.Create((a, b) =>
                Compare((a.Subject, b.Subject), (a.Predicate, b.Predicate)))),
            ImmutableSortedSet.Create<RDFTripleKeyWithPartition>(Comparer<RDFTripleKeyWithPartition>.Create((a, b) =>
                Compare((a.Partition, b.Partition), (a.Predicate, b.Predicate), (a.Subject, b.Subject)))));

        public InMemoryRDFTripleStoreTable Set(RDFTriple item)
        {
            var key = item.AsKey();
            var others = Remove(key);
            return new InMemoryRDFTripleStoreTable(
                others.Items.Add(key, item),
                others.KeysBySubject.Add(key),
                others.KeysByPartition.Add(ToKeyWithPartition(item)));
        }

        public InMemoryRDFTripleStoreTable Remove(RDFTripleKey key)
        {
            return Items.TryGetValue(key, out var item)
                ? new InMemoryRDFTripleStoreTable(
                    Items.Remove(key),
                    KeysBySubject.Remove(key),
                    KeysByPartition.Remove(ToKeyWithPartition(item)))
                : this;
        }

        private static RDFTripleKeyWithPartition ToKeyWithPartition(RDFTriple item)
        {
            return new RDFTripleKeyWithPartition(item.Subject, item.Predicate, item.Partition);
        }

        private static int Compare(params ReadOnlySpan<(string A, string B)> parts)
        {
            foreach (var (a, b) in parts)
            {
                var result = string.CompareOrdinal(a, b);
                if (result != 0)
                {
                    return result;
                }
            }

            return 0;
        }
    }
}
