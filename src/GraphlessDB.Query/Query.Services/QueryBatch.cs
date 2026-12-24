/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Immutable;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services
{
    /// <summary>
    /// The next items of a query, in order. There can be none even if there are more to come.
    /// </summary>
    /// <param name="Items">The items.</param>
    /// <param name="IsMoreKnown">There is certain to be another item after these.</param>
    internal sealed record QueryBatch<T>(ImmutableList<RelayEdge<T>> Items, bool IsMoreKnown = false);
}
