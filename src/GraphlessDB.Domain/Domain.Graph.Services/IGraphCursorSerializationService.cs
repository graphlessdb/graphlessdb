namespace GraphlessDB.Domain.Graph.Services
{
    public interface IGraphCursorSerializationService
    {
        string Serialize(Cursor value);

        Cursor Deserialize(string value);
    }
}
