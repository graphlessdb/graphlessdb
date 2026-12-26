using GraphlessDB.Collections;

namespace GraphlessDB.Domain.Graph
{
    public sealed record Cursor(ImmutableTree<string, CursorNode> Items)
    {
        public static Cursor Create(CursorNode root)
        {
            return new Cursor(ImmutableTree<string, CursorNode>.Empty.AddNode("[0]", root));
        }
    }
}
