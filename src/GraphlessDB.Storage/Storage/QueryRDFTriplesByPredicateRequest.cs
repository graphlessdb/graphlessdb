namespace GraphlessDB.Storage
{
    public sealed record QueryRDFTriplesByPartitionAndPredicateRequest(
        string TableName,
        string Partition,
        string PredicateBeginsWith,
        RDFTripleKeyWithPartition? ExclusiveStartKey,
        bool ScanIndexForward,
        int Limit,
        bool ConsistentRead,
        bool DisableInconsistentCacheRead);
}
