namespace GraphlessDB.Domain.Graph
{
    public sealed record EdgeSchema(
        string Name,
        string NodeInType,
        EdgeCardinality NodeInCardinality,
        string NodeOutType,
        EdgeCardinality NodeOutCardinality
    );
}
