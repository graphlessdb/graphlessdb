namespace GraphlessDB.Storage
{
    public sealed record UpdateRDFTripleAllEdgesVersion(
        string TableName,
        RDFTripleKey Key,
        VersionDetailCondition VersionDetailCondition,
        int AllEdgesVersion);
}
