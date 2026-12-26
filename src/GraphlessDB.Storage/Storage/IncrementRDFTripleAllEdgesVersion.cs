namespace GraphlessDB.Storage
{
    public sealed record IncrementRDFTripleAllEdgesVersion(
        string TableName,
        RDFTripleKey Key,
        VersionDetailCondition VersionDetailCondition);
}
