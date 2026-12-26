using System;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using GraphlessDB.DynamoDB.Transactions.Storage;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    internal static class LockOrder
    {
        public static async Task<ImmutableList<int>> GetAsync(
            IRequestService requestService, AmazonDynamoDBRequest request, CancellationToken cancellationToken)
        {
            return [.. (await requestService.GetItemRequestDetailsAsync(request, cancellationToken).ConfigureAwait(false))
                .Select((detail, index) => (Text: ToText(detail.Key), Index: index))
                .OrderBy(i => i.Text, StringComparer.Ordinal)
                .Select(i => i.Index)];
        }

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
