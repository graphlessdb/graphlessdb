namespace GraphlessDB.Storage
{
    public abstract record StoreType()
    {
        public sealed record Cached : StoreType;

        public sealed record Data : StoreType;
    }
}
