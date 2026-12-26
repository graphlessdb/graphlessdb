namespace GraphlessDB.Query
{
    public sealed record NodeOrder(OrderItem? Item)
    {
        public static readonly NodeOrder Empty = new((OrderItem?)null);
    }
}
