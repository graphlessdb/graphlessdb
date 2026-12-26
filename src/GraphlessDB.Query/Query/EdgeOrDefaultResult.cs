

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public sealed record EdgeResult(
        string? ChildCursor,
        string Cursor,
        bool NeedsMoreData,
        bool HasMoreData,
        RelayEdge<IEdge>? Edge) : GraphResult(ChildCursor, Cursor, NeedsMoreData, HasMoreData);
}
