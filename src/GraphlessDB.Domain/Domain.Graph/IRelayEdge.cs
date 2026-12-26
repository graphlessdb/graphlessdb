namespace GraphlessDB.Domain.Graph
{
    public interface IRelayEdge<T>
    {
        string Cursor { get; }

        T Node { get; }
    }
}
