using System;

namespace GraphlessDB.Domain.Graph
{
    public static class EdgeExtensions
    {
        public static T Update<T>(this T source)
        where T : IEdge
        {
            return source with
            {
                UpdatedAt = DateTime.UtcNow,
            };
        }

        public static T Delete<T>(this T source)
        where T : IEdge
        {
            return source with
            {
                DeletedAt = DateTime.UtcNow,
            };
        }

        public static EdgeKey ToEdgeKey<T>(this T source)
        where T : IEdge
        {
            return new EdgeKey(source.GetType().Name, source.InId, source.OutId);
        }
    }
}
