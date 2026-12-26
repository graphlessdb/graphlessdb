using System.Linq;

namespace GraphlessDB.Query
{
    public static class IdFilterExtensions
    {
        public static bool IsMatch(this IdFilter source, string value)
        {
            if (source.Eq != null && value != source.Eq)
            {
                return false;
            }

            if (source.In?.Any(v => v == value) == false)
            {
                return false;
            }

            if (source.Ne != null && value == source.Ne)
            {
                return false;
            }

            return true;
        }
    }
}

