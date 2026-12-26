using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record QueryRDFTriplesResponse(
        ImmutableList<RDFTriple> Items,
        bool HasNextPage,
        RDFTripleStoreConsumedCapacity ConsumedCapacity);
}
