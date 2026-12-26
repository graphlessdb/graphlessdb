using GraphlessDB.Domain.Graph.Services;


namespace GraphlessDB.Query.Services
{
    internal sealed class EmptyGraphQueryablePropertyService : IGraphQueryablePropertyService
    {
        public bool IsQueryableProperty(string typeName, string propertyName)
        {
            return false;
        }
    }
}
