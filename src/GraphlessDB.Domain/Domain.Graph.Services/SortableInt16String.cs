using System.Globalization;

namespace GraphlessDB.Domain.Graph.Services
{
    internal static class SortableInt16String
    {
        public static string ToString(short value)
        {
            return SortableNumber.Encode(value.ToString(CultureInfo.InvariantCulture), NumberKind.Integer);
        }

        public static short ToInt16(string value)
        {
            return short.Parse(SortableNumber.Decode(value, NumberKind.Integer), CultureInfo.InvariantCulture);
        }
    }
}
