using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record ScanRDFTriplesResponse(
        ImmutableList<RDFTriple> Items,
        bool HasNextPage,
        RDFTripleStoreConsumedCapacity ConsumedCapacity);
}
