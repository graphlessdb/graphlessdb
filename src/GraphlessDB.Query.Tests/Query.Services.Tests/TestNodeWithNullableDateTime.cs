using System;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed record TestNodeWithNullableDateTime(
        string Id,
        VersionDetail Version,
        DateTime CreatedAt,
        DateTime UpdatedAt,
        DateTime DeletedAt,
        DateTime? NullableDateTime) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt);
}
