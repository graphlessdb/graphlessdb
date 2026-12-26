namespace GraphlessDB.Storage
{
    public sealed record RDFTripleStoreOptions
    {
        public bool ScopeCacheEnabled { get; set; }

        public bool BatchingEnabled { get; set; }

        public bool TrackConsumedCapacity { get; set; }
    }
}
