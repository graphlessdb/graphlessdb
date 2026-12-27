using System;

namespace GraphlessDB.Domain.Graph
{
    public static class NodeExtensions
    {
        public static T Update<T>(this T source, TimeProvider? timeProvider = null)
        where T : INode
        {
            return source with
            {
                UpdatedAt = (timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime,
                Version = source.Version with
                {
                    NodeVersion = source.Version.NodeVersion + 1
                }
            };
        }

        public static T Delete<T>(this T source, TimeProvider? timeProvider = null)
        where T : INode
        {
            return source with
            {
                DeletedAt = (timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime,
                Version = source.Version with
                {
                    NodeVersion = source.Version.NodeVersion + 1
                }
            };
        }
    }
}
