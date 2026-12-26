namespace GraphlessDB.Storage
{
    public sealed record CheckRDFTripleVersion(string TableName, RDFTripleKey Key, VersionDetailCondition VersionDetailCondition);
}
