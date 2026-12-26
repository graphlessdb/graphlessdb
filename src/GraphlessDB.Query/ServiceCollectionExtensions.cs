using GraphlessDB.Query;
using GraphlessDB.Query.Services;
using Microsoft.Extensions.DependencyInjection;

namespace GraphlessDB
{
    public static class ServiceCollectionExtensions
    {
        public static IServiceCollection AddGraphlessDBQuery(
            this IServiceCollection source)
        {
            return source
                .AddScoped<IGraphHouseKeepingService, GraphHouseKeepingService>()
                .AddScoped<IGraphQueryExecutionService, GraphQueryExecutionService>()
                .AddScoped<IGraphNodeFilterDataLayerService, EmptyGraphNodeFilterDataLayerService>()
                .AddScoped<IGraphNodeFilterService, GraphNodeFilterService>()
                .AddScoped<IGraphEdgeFilterService, GraphEdgeFilterService>()
                ;
        }
    }
}
