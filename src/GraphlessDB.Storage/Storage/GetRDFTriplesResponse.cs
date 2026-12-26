using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record GetRDFTriplesResponse(
        ImmutableList<RDFTriple?> Items,
        RDFTripleStoreConsumedCapacity ConsumedCapacity);
}
