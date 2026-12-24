/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed record Row(string Key, RDFTriple Item);
}
