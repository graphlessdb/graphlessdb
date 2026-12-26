using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph
{
    public sealed record HasPropCursorQueryCursor(int Index, PartitionPosition Position, HasPropCursorPartitionCursor? Cursor);
}
