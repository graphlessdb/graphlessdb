namespace GraphlessDB.Query
{
    public sealed record EdgeOptions(string? Tag)
    {
        public static readonly EdgeOptions Default = new((string?)null);
    }
}
