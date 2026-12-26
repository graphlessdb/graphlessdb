namespace GraphlessDB.Domain.Graph
{
    public static class CursorNodeExtensions
    {
        public static string GetKey(this CursorNode source)
        {
            return source.ToString();
        }
    }
}
