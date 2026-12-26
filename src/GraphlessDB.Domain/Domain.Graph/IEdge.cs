using System;
using System.Diagnostics.CodeAnalysis;

namespace GraphlessDB.Domain.Graph
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)]
    public abstract record IEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId)
    : IEntity(CreatedAt, UpdatedAt, DeletedAt);
}
