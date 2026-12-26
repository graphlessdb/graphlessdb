using System.Collections.Immutable;
using System.Text.Json.Serialization;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    [JsonSerializable(typeof(ImmutableList<ItemRecord>))]
    public partial class ItemImageStoreSerializerContext : JsonSerializerContext;
}
