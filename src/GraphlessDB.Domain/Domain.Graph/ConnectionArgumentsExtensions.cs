

using GraphlessDB.Storage;


namespace GraphlessDB.Domain.Graph
{
    public static class ConnectionArgumentsExtensions
    {
        public static bool HasCursor(this ConnectionArguments source)
        {
            return source.CursorOrDefault() != null;
        }

        public static string? CursorOrDefault(this ConnectionArguments source)
        {
            var value = source.First.HasValue ? source.After : source.Before;
            if (value is { Length: 0 })
            {
                throw new GraphlessDBOperationException("Empty cursor string not expected");
            }

            return value;
        }

        public static string Cursor(this ConnectionArguments source)
        {
            return source.CursorOrDefault() ?? throw new GraphlessDBOperationException("Cursor is missing");
        }

        public static int Count(this ConnectionArguments source)
        {
            return source.First ?? source.Last ?? throw new GraphlessDBOperationException("Count is missing");
        }

        public static ConnectionArguments WithCursor(this ConnectionArguments source, string? value)
        {
            return source.First.HasValue
                ? new ConnectionArguments(source.First, value, null, null)
                : new ConnectionArguments(null, null, source.Last, value);
        }


        public static ConnectionArguments WithCount(this ConnectionArguments source, int count)
        {
            return source.First.HasValue
                ? new ConnectionArguments(count, source.After, null, null)
                : new ConnectionArguments(null, null, count, source.Before);
        }
    }
}
