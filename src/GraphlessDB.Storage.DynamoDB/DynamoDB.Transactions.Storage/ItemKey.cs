using System.Collections.Immutable;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed record ItemKey(string TableName, ImmutableDictionarySequence<string, ImmutableAttributeValue> Key)
    {
        public static ItemKey Create(string tableName, ImmutableDictionary<string, AttributeValue> mutableKey)
        {
            return new ItemKey(tableName,
                mutableKey.ToImmutableDictionary(
                    k => k.Key,
                    v => ImmutableAttributeValue.Create(v.Value)).ToImmutableDictionarySequence());
        }
    }
}
