/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Threading.Tasks;
using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph.Services
{
    /// <summary>
    /// A query for the rows with a predicate that begins with Prefix and then KeyPrefix.
    /// </summary>
    /// <param name="Prefix">What comes before the key.</param>
    /// <param name="KeyPrefix">How the wanted keys begin.</param>
    /// <param name="IsMatch">Whether a row is wanted, given its value, if its predicate does not say.</param>
    /// <param name="ReadAsync">Reads some rows, given the beginning of the predicate and the predicate to start after.</param>
    internal sealed record RowQuery(
        string Prefix,
        string KeyPrefix,
        Func<string, bool>? IsMatch,
        Func<string, string?, Task<QueryRDFTriplesResponse>> ReadAsync);
}
