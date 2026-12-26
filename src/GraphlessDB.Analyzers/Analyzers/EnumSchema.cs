using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.Analyzers
{
    public sealed record EnumSchema(string Name, ImmutableListSequence<string> Values);
}
