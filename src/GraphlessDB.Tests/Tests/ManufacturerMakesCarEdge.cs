using System;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Tests
{
    public sealed record ManufacturerMakesCarEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId)
    : IEdge(CreatedAt, UpdatedAt, DeletedAt, InId, OutId)
    {
        public static ManufacturerMakesCarEdge New(string inId, string outId)
        {
            var now = DateTime.UtcNow;
            return new ManufacturerMakesCarEdge(now, now, DateTime.MinValue, inId, outId);
        }
    }
}
