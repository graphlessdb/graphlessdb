using System;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed class GraphEntityTypeNativeService(IOptionsSnapshot<GraphEntityTypeNativeServiceOptions> options) : IGraphEntityTypeService
    {
        public Type GetEntityType(string typeName)
        {
            return options.Value.TypeMappings[typeName];
        }
    }
}
