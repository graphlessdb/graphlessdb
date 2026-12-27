using System;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed record TestNodeWithBoolProperty(string Id, VersionDetail Version, DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt)
    {
        public bool BoolProp { get; set; }

        public static TestNodeWithBoolProperty New()
        {
            var now = TestClock.Now;
            return new TestNodeWithBoolProperty(
                GlobalId.Get<TestNodeWithBoolProperty>(Guid.NewGuid().ToString()),
                VersionDetail.New,
                now,
                now,
                DateTime.MinValue)
            {
                BoolProp = true
            };
        }
    }
}
