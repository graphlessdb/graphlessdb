namespace GraphlessDB.Domain.Graph
{
    public sealed record HasInEdgePropCursor(string Subject, string EdgeTypeName, string NodeOutId, string PropertyValue);
}
