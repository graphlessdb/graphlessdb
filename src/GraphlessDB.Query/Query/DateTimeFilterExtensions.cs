/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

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

            // if (filter.Ne != null && value == filter.Ne)
            // {
            //     return false;
            // }

            if (source.Le != null && !QueryDecisions.IsAtMost(value.CompareTo(source.Le.Value)))
            {
                return false;
            }

            // public string? Lt { get; set; }
            if (source.Lt != null && !QueryDecisions.IsBelow(value.CompareTo(source.Lt.Value)))
            {
                return false;
            }

            // public string? Ge { get; set; }
            if (source.Ge != null && !QueryDecisions.IsAtLeast(value.CompareTo(source.Ge.Value)))
            {
                return false;
            }

            // public string? Gt { get; set; }
            if (source.Gt != null && !QueryDecisions.IsAbove(value.CompareTo(source.Gt.Value)))
            {
                return false;
            }

            return true;
        }
    }
}
