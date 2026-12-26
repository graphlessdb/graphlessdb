using System.Globalization;

namespace GraphlessDB.Domain.Graph.Services
{
    internal static class SortableSingleString
    {
        public static string ToString(float value)
        {
            return SortableNumber.Encode(value.ToString(CultureInfo.InvariantCulture), NumberKind.FloatingPoint);
        }

        public static float ToSingle(string value)
        {
            return float.Parse(SortableNumber.Decode(value, NumberKind.FloatingPoint), CultureInfo.InvariantCulture);
        }
    }
}
