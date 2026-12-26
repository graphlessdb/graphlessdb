namespace GraphlessDB.Storage
{
    public sealed record DeleteRDFTriple(string TableName, RDFTripleKey Key, VersionDetailCondition VersionDetailCondition);
}
