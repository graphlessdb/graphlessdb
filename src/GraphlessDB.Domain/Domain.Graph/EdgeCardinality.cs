/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

namespace GraphlessDB.Domain.Graph
{
    public enum EdgeCardinality
    {
        ZeroOrOne = 0,
        ZeroOrMany = 1,
        One = 2,
        OneOrMany = 3,
    }
}
