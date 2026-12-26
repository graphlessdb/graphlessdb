/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Threading.Tasks;
using GraphlessDB.Linq;
using GraphlessDB.Text;
using GraphDecisions = GraphlessDB.Verified.GraphDecision.__default;
using StoreDecisions = GraphlessDB.Verified.StoreDecision.__default;

namespace GraphlessDB.Domain.Graph.Services
{
    /// <summary>
    /// Makes one page from the results of several queries, such as one for each partition. A row's key is its predicate
    /// after what is the same for every row of a query, and a cursor gives the key of the last row of a page. So any
    /// cursor can be read from in either direction, and stays valid if its row is deleted.
    /// src/Verification/GraphPages.dfy proves that each row is read once and in order.
    /// </summary>
    internal static class RowPages
    {
        public static async Task<RowPage> ReadAsync(RowQuery query, string? cursorKey, bool forward, int limit)
        {
            var prefix = query.Prefix + query.KeyPrefix;
            string? startPredicate = null;
            if (cursorKey != null)
            {
                var start = GraphDecisions.StartAfter(
                    cursorKey.StartsWith(query.KeyPrefix, StringComparison.Ordinal),
                    Utf8Text.Comparer.Compare(cursorKey, query.KeyPrefix) < 0,
                    forward);
                if (start.is_Nowhere)
                {
                    return new RowPage([], false);
                }

                startPredicate = start.is_AtCursor ? query.Prefix + cursorKey : null;
            }

            var rows = ImmutableList<Row>.Empty;
            while (true)
            {
                var response = await query.ReadAsync(prefix, startPredicate).ConfigureAwait(false);
                rows = rows.AddRange(response
                    .Items
                    .Where(item => query.IsMatch == null || query.IsMatch(item.Object))
                    .Select(item => new Row(item.Predicate[query.Prefix.Length..], item)));
                if (query.IsMatch == null)
                {
                    return new RowPage(rows, response.HasNextPage);
                }

                // There may be more, but not that match, so read until there is one too many or none are left
                if (response.Items.IsEmpty || !StoreDecisions.ReadOn(rows.Count, limit, response.HasNextPage))
                {
                    return new RowPage(rows, false);
                }

                startPredicate = response.Items[^1].Predicate;
            }
        }

        /// <summary>
        /// The first rows in order of their keys, leaving out those that were found by more than one query.
        /// </summary>
        public static RowPage Merge(IReadOnlyCollection<RowPage> pages, bool forward, int limit)
        {
            var rows = pages
                .SelectMany(page => page.Rows)
                .OrderByDirection(row => row.Key, !forward, Utf8Text.Comparer)
                .DistinctBy(row => row.Key)
                .ToImmutableList();

            return Truncate(rows, pages.Any(page => page.HasNextPage), limit);
        }

        public static RowPage Truncate(ImmutableList<Row> rows, bool anyQueryHasMore, int limit)
        {
            return new RowPage(
                [.. rows.Take(limit)],
                GraphDecisions.HasMore(rows.Count, limit, anyQueryHasMore));
        }
    }
}
