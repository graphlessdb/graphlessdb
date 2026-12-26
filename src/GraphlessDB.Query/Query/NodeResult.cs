

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public sealed record NodeResult(
        string? ChildCursor,
        string Cursor,
        bool NeedsMoreData,
        bool HasMoreData,
        RelayEdge<INode>? Node) : GraphResult(ChildCursor, Cursor, NeedsMoreData, HasMoreData);
}
