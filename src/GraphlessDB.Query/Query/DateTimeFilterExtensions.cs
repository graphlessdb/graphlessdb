using System;
using QueryDecisions = GraphlessDB.Verified.QueryDecision.__default;

namespace GraphlessDB.Query
{
    public static class DateTimeFilterExtensions
    {
        public static bool IsMatch(this DateTimeFilter source, DateTime value)
        {
            if (source.Eq != null && value != source.Eq)
            {
                return false;
            }

            if (source.Le != null && !QueryDecisions.IsAtMost(value.CompareTo(source.Le.Value)))
            {
                return false;
            }

            if (source.Lt != null && !QueryDecisions.IsBelow(value.CompareTo(source.Lt.Value)))
            {
                return false;
            }

            if (source.Ge != null && !QueryDecisions.IsAtLeast(value.CompareTo(source.Ge.Value)))
            {
                return false;
            }

            if (source.Gt != null && !QueryDecisions.IsAbove(value.CompareTo(source.Gt.Value)))
            {
                return false;
            }

            return true;
        }
    }
}
