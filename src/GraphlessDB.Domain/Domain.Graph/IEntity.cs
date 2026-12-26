using System;

namespace GraphlessDB.Domain.Graph
{
    public abstract record IEntity(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt);
}
