namespace GraphlessDB.Storage
{
    public sealed record RDFTripleKeyRequest(string Subject, string Predicate, string TableName, bool ConsistentRead);
}
