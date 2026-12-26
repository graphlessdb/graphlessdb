using System.Globalization;

namespace GraphlessDB.Domain.Graph.Services
{
    internal static class SortableInt64String
    {
        public static string ToString(long value)
        {
            return SortableNumber.Encode(value.ToString(CultureInfo.InvariantCulture), NumberKind.Integer);
        }

        public static long ToInt64(string value)
        {
            return long.Parse(SortableNumber.Decode(value, NumberKind.Integer), CultureInfo.InvariantCulture);
        }
    }
}
