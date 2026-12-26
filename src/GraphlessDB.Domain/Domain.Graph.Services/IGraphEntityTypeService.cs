using System;

namespace GraphlessDB.Domain.Graph.Services
{
    public interface IGraphEntityTypeService
    {
        Type GetEntityType(string typeName);
    }
}
