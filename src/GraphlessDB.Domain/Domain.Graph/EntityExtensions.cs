using System;

namespace GraphlessDB.Domain.Graph
{
    public static class EntityExtensions
    {
        public static string ToKey(this IEntity source)
        {
            return source switch
            {
                IEdge edge => edge.ToEdgeKey().ToString(),
                INode node => node.Id,
                _ => throw new NotSupportedException(),
            };
        }
    }
}
