using System.Linq;

namespace GraphlessDB.Query
{
    public static class EnumFilterExtensions
    {
        public static bool IsMatch<T>(this EnumFilter<T> source, T? value) where T : struct
        {
            return ((EnumFilter)source.GetValueFilter()).IsMatch(value);
        }

        public static bool IsMatch(this EnumFilter source, object? value)
        {
            if (source.Eq?.Equals(value) == false)
            {
                return false;
            }

            if (source.In?.Contains(value) == false)
            {
                return false;
            }

            return true;
        }

    }
}
