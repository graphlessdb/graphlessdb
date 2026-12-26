using Microsoft.Extensions.DependencyInjection;

namespace GraphlessDB
{
    public static class ServiceCollectionExtensions
    {
        public static IServiceCollection AddGraphlessDBWithDynamoDB(
            this IServiceCollection source)
        {
            return source
                .AddScoped<IGraphDB, GraphDB>()
                .AddGraphlessDBDomainGraph()
                .AddGraphlessDBQuery()
                .AddGraphlessDBDynamoDBStorage();
        }
    }
}
