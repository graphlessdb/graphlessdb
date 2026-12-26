using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record WriteRDFTriplesRequest(
        string ClientRequestToken,
        bool DisableTransaction,
        ImmutableList<WriteRDFTriple> Items);
}
