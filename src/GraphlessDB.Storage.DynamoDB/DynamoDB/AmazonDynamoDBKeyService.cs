using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB
{
    public sealed class AmazonDynamoDBKeyService(ITableSchemaService tableSchemaService) : IAmazonDynamoDBKeyService
    {
        public async Task<ImmutableDictionary<string, AttributeValue>> CreateKeyMapAsync(
            string tableName,
            ImmutableDictionary<string, AttributeValue> item,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(tableName);
            ArgumentNullException.ThrowIfNull(item);

            var schema = await tableSchemaService.GetTableSchemaAsync(tableName, cancellationToken).ConfigureAwait(false);
            var key = ImmutableDictionary.CreateBuilder<string, AttributeValue>();
            foreach (var element in schema)
            {
                key.Add(element.AttributeName, item[element.AttributeName]);
            }

            return key.ToImmutableDictionary();
        }
    }
}
