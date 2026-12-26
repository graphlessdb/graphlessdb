namespace GraphlessDB.Domain.Graph.Services
{
    public interface IGraphQueryablePropertyService
    {
        bool IsQueryableProperty(string typeName, string propertyName);
    }
}
