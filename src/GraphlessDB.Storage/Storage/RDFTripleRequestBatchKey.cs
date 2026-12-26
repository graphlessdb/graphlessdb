namespace GraphlessDB.Storage
{
    public sealed record RDFTripleRequestBatchKey(string TableName, bool ConsistentRead);
}
