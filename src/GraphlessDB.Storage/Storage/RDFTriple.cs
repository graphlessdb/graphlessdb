namespace GraphlessDB.Storage
{
#pragma warning disable CA1720 // Reason: this name is public, so changing it would break callers.
    public sealed record RDFTriple(
        string Subject,
        string Predicate,
        string IndexedObject,
        string @Object,
        string Partition,
        VersionDetail? VersionDetail);
#pragma warning restore CA1720
}
