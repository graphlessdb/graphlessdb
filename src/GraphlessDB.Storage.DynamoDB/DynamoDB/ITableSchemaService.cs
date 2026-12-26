using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB
{
    public interface ITableSchemaService
    {
        Task<ImmutableList<KeySchemaElement>> GetTableSchemaAsync(string tableName, CancellationToken cancellationToken);
    }
}
