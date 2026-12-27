using System;

namespace GraphlessDB.Domain.Graph
{
    public static class EdgeExtensions
    {
        public static T Update<T>(this T source, TimeProvider? timeProvider = null)
        where T : IEdge
        {
            return source with
            {
                UpdatedAt = (timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime,
            };
        }

        public static T Delete<T>(this T source, TimeProvider? timeProvider = null)
        where T : IEdge
        {
            return source with
            {
                DeletedAt = (timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime,
            };
        }

        public static EdgeKey ToEdgeKey<T>(this T source)
        where T : IEdge
        {
            return new EdgeKey(source.GetType().Name, source.InId, source.OutId);
        }
    }
}
