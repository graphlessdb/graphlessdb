using System.Text.Json.Serialization;

namespace GraphlessDB.Tests
{
    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(Car))]
    [JsonSerializable(typeof(User))]
    [JsonSerializable(typeof(Manufacturer))]
    [JsonSerializable(typeof(UserOwnsCarEdge))]
    [JsonSerializable(typeof(UserLikesUserEdge))]
    [JsonSerializable(typeof(ManufacturerMakesCarEdge))]
    public partial class GraphlessDBTestContext : JsonSerializerContext;
}
