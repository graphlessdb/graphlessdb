using System;
using System.Threading.Tasks;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed record RowQuery(
        string Prefix,
        string KeyPrefix,
        Func<string, bool>? IsMatch,
        Func<string, string?, Task<QueryRDFTriplesResponse>> ReadAsync);
}
