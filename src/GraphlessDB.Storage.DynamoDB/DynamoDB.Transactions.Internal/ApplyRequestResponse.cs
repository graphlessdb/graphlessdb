using System.Collections.Immutable;
using Amazon.Runtime;
using GraphlessDB.DynamoDB.Transactions.Storage;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    public sealed record ApplyRequestResponse(
        Transaction Transaction,
        AmazonWebServiceResponse AmazonWebServiceResponse,
        ImmutableDictionary<ItemKey, ItemTransactionState> ItemTransactionStates,
        ImmutableDictionary<ItemKey, ItemRecord> ItemsToBackupByKey);
}
