using GraphlessDB.Domain.Graph.Services;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class TestGraphQueryablePropertyService(bool isQueryable) : IGraphQueryablePropertyService
    {
        private readonly bool _isQueryable = isQueryable;

        public bool IsQueryableProperty(string typeName, string propertyName)
        {
            return _isQueryable;
        }
    }
}
