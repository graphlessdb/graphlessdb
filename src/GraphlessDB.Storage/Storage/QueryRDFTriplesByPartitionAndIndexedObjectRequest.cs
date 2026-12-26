namespace GraphlessDB.Storage
{
    public sealed record QueryRDFTriplesByPartitionAndIndexedObjectRequest(
        string TableName,
        string Partition,
        string IndexedObjectBeginsWith,
        RDFTripleKeyWithPartition? ExclusiveStartKey,
        bool ScanIndexForward,
        int Limit,
        bool ConsistentRead);
}
