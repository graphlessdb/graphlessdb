namespace GraphlessDB.Storage
{
    public sealed record ScanRDFTriplesRequest(
        string TableName,
        RDFTripleKey? ExclusiveStartKey,
        int Limit,
        bool ConsistentRead,
        bool DisableInconsistentCacheRead);
}
