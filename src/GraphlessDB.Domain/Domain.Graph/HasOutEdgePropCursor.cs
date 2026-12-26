namespace GraphlessDB.Domain.Graph
{
    public sealed record HasOutEdgePropCursor(string Subject, string EdgeTypeName, string NodeInId, string PropertyValue);
}
