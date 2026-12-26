namespace GraphlessDB.Storage
{
    public sealed record UpdateRDFTriple(string TableName, RDFTriple Item, VersionDetailCondition VersionDetailCondition);
}
