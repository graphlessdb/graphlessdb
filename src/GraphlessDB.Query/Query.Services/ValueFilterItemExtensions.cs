/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Diagnostics.CodeAnalysis;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services
{
    internal static class ValueFilterItemExtensions
    {
        /// <summary>
        /// Does the node's or edge's property match? No filter matches a property that has no value.
        /// </summary>
        [UnconditionalSuppressMessage("ReflectionAnalysis", "IL2075:DynamicallyAccessedMembersAttribute")]
        public static bool IsMatch(this ValueFilterItem source, object entity)
        {
            var property = entity.GetType().GetProperty(source.Name)
                ?? throw new GraphlessDBOperationException($"Expected property '{source.Name}' was missing");

            return (source.Value, property.GetValue(entity)) switch
            {
                (EnumFilter filter, var value) => filter.IsMatch(value),
                (IdFilter or StringFilter or DateTimeFilter, null) => false,
                (IdFilter filter, string value) => filter.IsMatch(value),
                (StringFilter filter, string value) => filter.IsMatch(value),
                (DateTimeFilter filter, DateTime value) => filter.IsMatch(value),
                _ => throw new NotSupportedException(),
            };
        }
    }
}
