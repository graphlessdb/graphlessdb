namespace GraphlessDB.Storage
{
    public sealed record VersionDetail(int NodeVersion, int AllEdgesVersion)
    {
        public static readonly VersionDetail New = new(0, 0);
    }
}
