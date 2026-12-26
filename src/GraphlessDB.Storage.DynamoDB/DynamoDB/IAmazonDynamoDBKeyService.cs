using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB
{
    public interface IAmazonDynamoDBKeyService
    {
        Task<ImmutableDictionary<string, AttributeValue>> CreateKeyMapAsync(
            string tableName,
            ImmutableDictionary<string, AttributeValue> item,
            CancellationToken cancellationToken);
    }
}
