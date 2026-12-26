namespace GraphlessDB.Domain.Graph
{
    public sealed record PageInfo(bool HasNextPage, bool HasPreviousPage, string StartCursor, string EndCursor)
    {
        public static readonly PageInfo Empty = new(false, false, string.Empty, string.Empty);
    }
}
