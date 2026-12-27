using System;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed record TestNodeWithNullableId(
        string Id,
        VersionDetail Version,
        DateTime CreatedAt,
        DateTime UpdatedAt,
        DateTime DeletedAt,
        string? NullableId) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt);
}
