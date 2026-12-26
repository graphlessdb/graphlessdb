/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Globalization;
using System.Numerics;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed class GraphSerializationService : IGraphSerializationService
    {
        /// <summary>
        /// Text that is the same whatever language the computer uses, and that sorts as the values do. Those that are only
        /// names, such as enums, sort by name. Changing how a value is written changes the keys of the rows that are stored.
        /// </summary>
        public string GetPropertyAsString(object? value)
        {
            return value switch
            {
                null => string.Empty,
                DateTime dateValue => SortableInt64String.ToString(dateValue.Ticks),
                // Those at the same instant are equal, wherever they are
                DateTimeOffset dateValue => SortableInt64String.ToString(dateValue.UtcTicks),
                TimeSpan timeValue => SortableInt64String.ToString(timeValue.Ticks),
                DateOnly or TimeOnly => Format("O"),
                short shortValue => SortableInt16String.ToString(shortValue),
                int intValue => SortableInt32String.ToString(intValue),
                long longValue => SortableInt64String.ToString(longValue),
                float floatValue => SortableSingleString.ToString(floatValue),
                double doubleValue => SortableDoubleString.ToString(doubleValue),
                decimal decimalValue => SortableDecimalString.ToString(decimalValue),
                sbyte or byte or ushort or uint or ulong or Int128 or UInt128 or BigInteger => SortableNumber.Encode(Format(null), NumberKind.Integer),
                Half => SortableNumber.Encode(Format(null), NumberKind.FloatingPoint),
                IFormattable => Format(null),
                _ => value.ToString() ?? string.Empty
            };

            string Format(string? format)
            {
                return ((IFormattable)value).ToString(format, CultureInfo.InvariantCulture);
            }
        }
    }
}
