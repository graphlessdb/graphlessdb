namespace GraphlessDB.Query
{
    public sealed record ToEdgeConnectionOptions(IEdgeFilter? Filter, IEdgeOrder? Order, int PageSize, string? Tag)
    {
        public static readonly ToEdgeConnectionOptions Default = new(null, null, 25, null);
    }
}
