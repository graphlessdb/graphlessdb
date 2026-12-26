using System.Collections.Immutable;

namespace GraphlessDB.Storage
{
    public sealed record GetRDFTriplesRequest(
        string TableName,
        ImmutableList<RDFTripleKey> Keys,
        bool ConsistentRead);
}
