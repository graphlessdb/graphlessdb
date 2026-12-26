/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

namespace GraphlessDB.Analyzers
{
    public enum EntityPropertyType
    {
        Id = 0,
#pragma warning disable CA1720 // Reason: this is the name of the type in a schema.
        String = 1,
#pragma warning restore CA1720
        DateTime = 2,
        Enum = 3,
    }
}
