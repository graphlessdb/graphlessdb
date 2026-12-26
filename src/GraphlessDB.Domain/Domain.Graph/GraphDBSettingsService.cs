using GraphlessDB.Domain.Graph.Services;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Domain.Graph
{
    public sealed class GraphDBSettingsService(IOptions<GraphOptions> options) : IGraphSettingsService
    {
        public GraphSettings GetGraphSettings()
        {
            return new GraphSettings(
                options.Value.TableName,
                options.Value.GraphName,
                options.Value.PartitionCount,
                options.Value.ByPredicateIndexName,
                options.Value.ByObjectIndexName);
        }
    }
}
