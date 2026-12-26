using System.Collections.Immutable;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    public interface ITestDynamoDBService
    {
        string GetTableName();

        ImmutableDictionary<string, AttributeValue> NewKey();
    }
}
