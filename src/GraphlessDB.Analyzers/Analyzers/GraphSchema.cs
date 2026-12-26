using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.Analyzers
{
    public sealed record GraphSchema(
        string Namespace,
        string Name,
        ImmutableListSequence<EnumSchema> Enums,
        ImmutableListSequence<Entity> Entities)
    {
        public static readonly GraphSchema Empty = new(
            string.Empty,
            string.Empty,
            ImmutableListSequence<EnumSchema>.Empty,
            ImmutableListSequence<Entity>.Empty);
    }
}
