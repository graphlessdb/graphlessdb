/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */
using System.Diagnostics.CodeAnalysis;

namespace GraphlessDB.Query
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)]
    public interface INodeFilter
    {
        DateTimeFilter? CreatedAt { get; set; }
    }
}
