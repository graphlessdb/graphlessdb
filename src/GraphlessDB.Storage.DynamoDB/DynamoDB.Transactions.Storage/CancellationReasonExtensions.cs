/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    /// <summary>
    /// DynamoDB gives a reason for each item of the request it was sent, which can be only part of what the caller asked for,
    /// and in another order. Callers go by position, so need one for each of their own.
    /// </summary>
    internal static class CancellationReasonExtensions
    {
        /// <summary>One for each item of the caller's request.</summary>
        /// <param name="reasons">Those that DynamoDB gave.</param>
        /// <param name="indexes">Where each item that was sent is in the caller's request.</param>
        /// <param name="count">How many items the caller's request has.</param>
        public static List<CancellationReason> InRequestOrder(
            this IEnumerable<CancellationReason>? reasons, IEnumerable<int> indexes, int count)
        {
            var reasonsByIndex = indexes.Zip(reasons ?? []).ToImmutableDictionary(k => k.First, v => v.Second);
            return [.. Enumerable.Range(0, count).Select(i => reasonsByIndex.GetValueOrDefault(i) ?? new CancellationReason { Code = "None" })];
        }

        /// <summary>Whether the caller asked for the item to be returned if its condition fails.</summary>
        public static bool ReturnsFailedItem(this TransactWriteItem item)
        {
            var returns = item.Put?.ReturnValuesOnConditionCheckFailure
                ?? item.Update?.ReturnValuesOnConditionCheckFailure
                ?? item.Delete?.ReturnValuesOnConditionCheckFailure
                ?? item.ConditionCheck?.ReturnValuesOnConditionCheckFailure;
            return returns == ReturnValuesOnConditionCheckFailure.ALL_OLD;
        }
    }
}
