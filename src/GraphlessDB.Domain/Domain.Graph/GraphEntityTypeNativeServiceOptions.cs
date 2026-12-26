

using System;
using System.Collections.Generic;


namespace GraphlessDB.Domain.Graph
{
    public class GraphEntityTypeNativeServiceOptions
    {
        public GraphEntityTypeNativeServiceOptions()
        {
            TypeMappings = [];
        }

        public Dictionary<string, Type> TypeMappings { get; }
    }
}
