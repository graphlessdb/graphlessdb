using System;
using System.Collections.Immutable;

namespace GraphlessDB.Domain.Graph
{
    public class NodesNotFoundException(ImmutableList<string> nodeIds) : Exception($"Nodes [{string.Join(",", nodeIds)}] could not be found")
    {
        public NodesNotFoundException()
            : this([])
        {
        }

        public NodesNotFoundException(string nodeKey)
            : this([nodeKey])
        {
        }

        public ImmutableList<string> NodeIds { get; } = nodeIds;
    }
}
