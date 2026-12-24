/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Globalization;

namespace GraphlessDB.Domain.Graph.Services
{
    internal static class SortableDecimalString
    {
        public static string ToString(decimal value)
        {
            return SortableNumber.Encode(value.ToString(CultureInfo.InvariantCulture), NumberKind.Decimal);
        }

        public static decimal ToDecimal(string value)
        {
            return decimal.Parse(SortableNumber.Decode(value, NumberKind.Decimal), CultureInfo.InvariantCulture);
        }
    }
}
