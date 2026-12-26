using System;

namespace GraphlessDB.Domain.Graph.Services
{
    internal interface IGraphEntitySerializationService
    {
        string SerializeNode(INode node, Type type);

        string SerializeEdge(IEdge edge, Type type);

        INode DeserializeNode(string value, Type type);

        IEdge DeserializeEdge(string value, Type type);
    }
}
