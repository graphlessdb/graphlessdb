using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB
{
    public sealed class TableSchemaService(IAmazonDynamoDB client) : ITableSchemaService, IDisposable
    {
        private readonly IAmazonDynamoDB _client = client;
        private readonly SemaphoreSlim _lock = new(1);
        private ImmutableDictionary<string, ImmutableList<KeySchemaElement>> _tableSchemaCache = [];

        public async Task<ImmutableList<KeySchemaElement>> GetTableSchemaAsync(string tableName, CancellationToken cancellationToken)
        {
            if (_tableSchemaCache.TryGetValue(tableName, out var schema))
            {
                return schema;
            }

            await _lock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (_tableSchemaCache.TryGetValue(tableName, out var schema2))
                {
                    return schema2;
                }

                var fetchedSchema = await _client.DescribeTableAsync(new DescribeTableRequest(tableName), cancellationToken).ConfigureAwait(false);
                _tableSchemaCache = _tableSchemaCache.Add(tableName, [.. fetchedSchema.Table.KeySchema]);
                return _tableSchemaCache[tableName];
            }
            finally
            {
                _lock.Release();
            }
        }

        public void Dispose()
        {
        }
    }
}
