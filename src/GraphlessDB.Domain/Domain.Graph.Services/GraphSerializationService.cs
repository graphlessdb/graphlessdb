using System;
using System.Globalization;
using System.Numerics;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed class GraphSerializationService : IGraphSerializationService
    {
        public string GetPropertyAsString(object? value)
        {
            return value switch
            {
                null => string.Empty,
                DateTime dateValue => SortableInt64String.ToString(dateValue.Ticks),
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
