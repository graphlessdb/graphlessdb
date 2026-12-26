namespace GraphlessDB.Storage.Services.InMemory
{
    public sealed record InMemoryRDFTripleStoreOptions
    {
        public int WritesBehind { get; set; }
    }
}
