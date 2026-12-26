

using GraphlessDB.Storage;


namespace GraphlessDB.Query
{
    public static class NodeConnectionResultExtensions
    {
        public static NodeConnectionResult EnsureValid(this NodeConnectionResult source)
        {
            if (source.ChildCursor is { Length: 0 })
            {
                throw new GraphlessDBOperationException("Empty ChildCursor was not expected");
            }

            if (source.Cursor is { Length: 0 })
            {
                throw new GraphlessDBOperationException("Empty Cursor was not expected");
            }

            return source;
        }
    }
}
