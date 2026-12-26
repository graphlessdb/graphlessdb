using System;

namespace GraphlessDB.Domain.Graph
{
    public sealed record CursorNode(
        HasTypeCursor? HasType,
        HasPropCursor? HasProp,
        HasInEdgeCursor? HasInEdge,
        HasInEdgePropCursor? HasInEdgeProp,
        HasOutEdgeCursor? HasOutEdge,
        HasOutEdgePropCursor? HasOutEdgeProp,
        IndexedCursor? Indexed,
        string? EndOfData)
    {
        public static readonly CursorNode Empty = new(null, null, null, null, null, null, null, null);
        public static readonly CursorNode EndOfDataNode = new(null, null, null, null, null, null, null, Guid.Empty.ToString());

        public static CursorNode CreateEndOfData()
        {
            return EndOfDataNode;
        }
    }
}
