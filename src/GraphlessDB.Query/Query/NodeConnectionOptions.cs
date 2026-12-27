namespace GraphlessDB.Query
{
    public sealed record NodeConnectionOptions(INodeFilter? Filter, INodeOrder? Order, int PageSize, string? Tag)
    {
        public static readonly NodeConnectionOptions Default = new(null, null, 25, null);
    }
}
