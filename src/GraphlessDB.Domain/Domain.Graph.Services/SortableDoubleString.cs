using System.Globalization;

namespace GraphlessDB.Domain.Graph.Services
{
    internal static class SortableDoubleString
    {
        public static string ToString(double value)
        {
            return SortableNumber.Encode(value.ToString(CultureInfo.InvariantCulture), NumberKind.FloatingPoint);
        }

        public static double ToDouble(string value)
        {
            return double.Parse(SortableNumber.Decode(value, NumberKind.FloatingPoint), CultureInfo.InvariantCulture);
        }
    }
}
