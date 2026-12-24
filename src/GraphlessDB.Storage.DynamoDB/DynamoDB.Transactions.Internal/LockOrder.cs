/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using GraphlessDB.DynamoDB.Transactions.Storage;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    /// <summary>
    /// The order in which a request too large for one DynamoDB transaction locks its items. If everyone uses the same order
    /// then whoever has the last item can always finish. Otherwise two requests can keep making each other fail, as
    /// Progress.tla shows.
    /// </summary>
    internal static class LockOrder
    {
        /// <summary>
        /// The position of each item in the request, in the order to lock them.
        /// </summary>
        public static async Task<ImmutableList<int>> GetAsync(
            IRequestService requestService, AmazonDynamoDBRequest request, CancellationToken cancellationToken)
        {
            return (await requestService.GetItemRequestDetailsAsync(request, cancellationToken))
                .Select((detail, index) => (Text: ToText(detail.Key), Index: index))
                .OrderBy(i => i.Text, StringComparer.Ordinal)
                .Select(i => i.Index)
                .ToImmutableList();
        }

        // Only has to differ between items, and to be the same for every process
        private static string ToText(ItemKey itemKey)
        {
            var attributes = itemKey
                .Key
                .Items
                .OrderBy(a => a.Key, StringComparer.Ordinal)
                .Select(a => $"{a.Key}={a.Value.S ?? a.Value.N ?? Convert.ToHexString([.. a.Value.B?.Items ?? []])}");
            return string.Join('\n', attributes.Prepend(itemKey.TableName));
        }
    }
}
