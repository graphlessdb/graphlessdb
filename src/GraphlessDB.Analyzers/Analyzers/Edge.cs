using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.Analyzers
{
    public sealed record Edge(
        string Name,
        NodeRef In,
        NodeRef Out,
        ImmutableListSequence<EntityProperty> Properties)
        : Entity(Name, Properties);
}
