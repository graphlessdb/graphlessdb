using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.Analyzers
{

    public abstract record Entity(
        string Name,
        ImmutableListSequence<EntityProperty> Properties);
}
