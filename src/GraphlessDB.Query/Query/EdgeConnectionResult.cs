

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public sealed record EdgeConnectionResult(
        string? ChildCursor,
        string Cursor,
        bool NeedsMoreData,
        bool HasMoreData,
        Connection<RelayEdge<IEdge>, IEdge> Connection) : GraphResult(ChildCursor, Cursor, NeedsMoreData, HasMoreData);
}
