using System;

namespace GraphlessDB.Domain.Graph
{
    public static class NodeExtensions
    {
        public static T Update<T>(this T source)
        where T : INode
        {
            return source with
            {
                UpdatedAt = DateTime.UtcNow,
                Version = source.Version with
                {
                    NodeVersion = source.Version.NodeVersion + 1
                }
            };
        }

        public static T Delete<T>(this T source)
        where T : INode
        {
            return source with
            {
                DeletedAt = DateTime.UtcNow,
                Version = source.Version with
                {
                    NodeVersion = source.Version.NodeVersion + 1
                }
            };
        }
    }
}
