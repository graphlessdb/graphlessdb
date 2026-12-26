namespace GraphlessDB.Storage
{
    public sealed record RDFTripleCacheEntry(RDFTripleKey Key, RDFTriple? Value);
}
