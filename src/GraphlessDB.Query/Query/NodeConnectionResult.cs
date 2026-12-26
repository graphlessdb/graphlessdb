

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public sealed record NodeConnectionResult(
        string? ChildCursor,
        string Cursor,
        bool NeedsMoreData,
        bool HasMoreData,
        Connection<RelayEdge<INode>, INode> Connection) : GraphResult(ChildCursor, Cursor, NeedsMoreData, HasMoreData);
}
