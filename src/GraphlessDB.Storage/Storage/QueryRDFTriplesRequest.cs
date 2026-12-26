namespace GraphlessDB.Storage
{
    public sealed record QueryRDFTriplesRequest(
        string TableName,
        string Subject,
        string PredicateBeginsWith,
        RDFTripleKey? ExclusiveStartKey,
        bool ScanIndexForward,
        int Limit,
        bool ConsistentRead,
        bool DisableInconsistentCacheRead);
}
