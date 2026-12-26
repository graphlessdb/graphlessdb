using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    internal static class CancellationReasonExtensions
    {
        public static List<CancellationReason> InRequestOrder(
            this IEnumerable<CancellationReason>? reasons, IEnumerable<int> indexes, int count)
        {
            var reasonsByIndex = indexes.Zip(reasons ?? []).ToImmutableDictionary(k => k.First, v => v.Second);
            return [.. Enumerable.Range(0, count).Select(i => reasonsByIndex.GetValueOrDefault(i) ?? new CancellationReason { Code = "None" })];
        }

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
