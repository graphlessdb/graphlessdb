using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed record HasTypeCursorQueryCursor(int Index, PartitionPosition Position, HasTypeCursorPartitionCursor? Cursor);
}
