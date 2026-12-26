using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public static class PageInfoExtensions
    {
        public static string? GetNullableStartCursor(this PageInfo source)
        {
            return string.IsNullOrEmpty(source.StartCursor)
                ? null
                : source.StartCursor;
        }

        public static string? GetNullableEndCursor(this PageInfo source)
        {
            return string.IsNullOrEmpty(source.EndCursor)
                ? null
                : source.EndCursor;
        }
    }
}
