namespace GraphlessDB.Query
{
    public sealed record EdgeConnectionOptions(IEdgeFilter? Filter, IEdgeOrder? Order, int PageSize, string? Tag)
    {
        public static readonly EdgeConnectionOptions Default = new(null, null, 25, null);
    }

    public sealed record EdgeConnectionOptions<TFilter, TOrder>(TFilter? Filter, TOrder? Order, int PageSize, string? Tag)
        where TFilter : class, IEdgeFilter
        where TOrder : class, IEdgeOrder
    {
        public static readonly EdgeConnectionOptions<TFilter, TOrder> Default = new(null, null, 25, null);
    }
}
