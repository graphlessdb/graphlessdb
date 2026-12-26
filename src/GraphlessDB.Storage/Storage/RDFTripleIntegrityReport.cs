using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record RDFTripleIntegrityReport(
        ImmutableList<RDFTriple> RdfTriplesWithNoMatchingLiveInstance,
        ImmutableList<RDFTriple> RdfTriplesWithNoMatchingTargetLiveInstance,
        ImmutableList<NodeIntegrity> NodeIntegrityErrors)
    {
        public static readonly RDFTripleIntegrityReport Empty = new([], [], []);
    }
}
