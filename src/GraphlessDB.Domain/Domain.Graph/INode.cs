using System;
using System.Diagnostics.CodeAnalysis;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)]
    public abstract record INode(string Id, VersionDetail Version, DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt)
        : IEntity(CreatedAt, UpdatedAt, DeletedAt);
}
