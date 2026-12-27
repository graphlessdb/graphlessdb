using System;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed record TestNodeWithNullableString(
        string Id,
        VersionDetail Version,
        DateTime CreatedAt,
        DateTime UpdatedAt,
        DateTime DeletedAt,
        string? StringProperty) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt);
}
