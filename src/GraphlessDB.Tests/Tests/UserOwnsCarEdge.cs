using System;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Tests
{
    public sealed record UserOwnsCarEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId)
    : IEdge(CreatedAt, UpdatedAt, DeletedAt, InId, OutId)
    {
        public static UserOwnsCarEdge New(string inId, string outId)
        {
            var now = DateTime.UtcNow;
            return new UserOwnsCarEdge(now, now, DateTime.MinValue, inId, outId);
        }
    }
}
