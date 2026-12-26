using System;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using GraphlessDB.Storage;

namespace GraphlessDB.DynamoDB.Storage.Services.Tests
{
    internal static class DynamoDBLocalGraphTable
    {
        private const string EndpointVariable = "GRAPHLESSDB_DYNAMODB_ENDPOINT";

        public const string SkipReason = $"{EndpointVariable} is not set";

        public static AmazonDynamoDBClient? TryCreateClient()
        {
            var endpoint = Environment.GetEnvironmentVariable(EndpointVariable);
            return string.IsNullOrEmpty(endpoint)
                ? null
                : new AmazonDynamoDBClient(
                    new BasicAWSCredentials("local", "local"),
                    new AmazonDynamoDBConfig { ServiceURL = endpoint });
        }

        public static async Task CreateAsync(AmazonDynamoDBClient client, string tableName)
        {
            await client.CreateTableAsync(new CreateTableRequest
            {
                TableName = tableName,
                KeySchema = [new(nameof(RDFTriple.Subject), KeyType.HASH), new(nameof(RDFTriple.Predicate), KeyType.RANGE)],
                AttributeDefinitions =
                [
                    new(nameof(RDFTriple.Subject), ScalarAttributeType.S),
                    new(nameof(RDFTriple.Predicate), ScalarAttributeType.S),
                    new(nameof(RDFTriple.Partition), ScalarAttributeType.S),
                ],
                GlobalSecondaryIndexes =
                [
                    new GlobalSecondaryIndex
                    {
                        IndexName = $"{tableName}ByPredicate",
                        KeySchema = [new(nameof(RDFTriple.Partition), KeyType.HASH), new(nameof(RDFTriple.Predicate), KeyType.RANGE)],
                        Projection = new Projection { ProjectionType = ProjectionType.ALL },
                    }
                ],
                BillingMode = BillingMode.PAY_PER_REQUEST,
            });
        }
    }
}
