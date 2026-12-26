namespace GraphlessDB.Query.Services
{
    internal readonly record struct QueryStart(string? Cursor, bool IsAt)
    {
        public static readonly QueryStart Beginning = new(null, false);

        public static QueryStart After(string? cursor)
        {
            return new QueryStart(cursor, false);
        }

        public static QueryStart At(string? cursor)
        {
            return new QueryStart(cursor, cursor != null);
        }
    }
}
