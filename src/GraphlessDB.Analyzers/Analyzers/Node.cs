using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.Analyzers
{
    public sealed record Node(
        string Name,
        ImmutableListSequence<EntityProperty> Properties)
        : Entity(Name, Properties);
}
