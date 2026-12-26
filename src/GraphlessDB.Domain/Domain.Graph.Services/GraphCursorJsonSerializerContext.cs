using System.Text.Json.Serialization;

namespace GraphlessDB.Domain.Graph.Services
{
    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(Cursor))]
    public partial class GraphCursorJsonSerializerContext : JsonSerializerContext;
}
