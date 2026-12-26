namespace GraphlessDB.Query
{
    public abstract record GraphResult(
        string? ChildCursor,
        string Cursor,
        bool NeedsMoreData,
        bool HasMoreData);
}
