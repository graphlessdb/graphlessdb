namespace GraphlessDB.Domain.Graph
{
    public sealed class RelayEdge<T>(string cursor, T node) : IRelayEdge<T>
    {
        public string Cursor { get; } = cursor;

        public T Node { get; } = node;
    }
}
