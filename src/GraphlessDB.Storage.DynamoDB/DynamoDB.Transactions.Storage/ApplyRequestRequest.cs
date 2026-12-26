using System.Collections.Immutable;
using Amazon.DynamoDBv2;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record ApplyRequestRequest(
        Transaction Transaction,
        AmazonDynamoDBRequest Request,
        int RequestId,
        ImmutableDictionary<ItemKey, ItemTransactionState> ItemTransactionStatesByKey,
        ImmutableDictionary<ItemKey, ItemRecord> ItemsToBackupByKey);
}
