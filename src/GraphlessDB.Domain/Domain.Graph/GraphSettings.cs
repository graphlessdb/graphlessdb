namespace GraphlessDB.Domain.Graph
{
    public sealed record GraphSettings(string TableName, string GraphName, int PartitionCount, string ByPredicateIndexName, string ByObjectIndexName);
}
