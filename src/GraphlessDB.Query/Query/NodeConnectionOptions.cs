namespace GraphlessDB.Query
{
    public sealed record NodeConnectionOptions<TNodeFilter, TNodeOrder>(TNodeFilter? Filter, TNodeOrder? Order, string? Tag)
        where TNodeFilter : class, INodeFilter
        where TNodeOrder : class, INodeOrder
    {
        public static readonly NodeConnectionOptions<TNodeFilter, TNodeOrder> Empty = new(null, null, null);
    }
}
