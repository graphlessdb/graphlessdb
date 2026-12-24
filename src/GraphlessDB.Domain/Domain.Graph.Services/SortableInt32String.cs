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
    internal static class SortableInt32String
    {
        public static string ToString(int value)
        {
            return SortableNumber.Encode(value.ToString(CultureInfo.InvariantCulture), NumberKind.Integer);
        }

        public static int ToInt32(string value)
        {
            return int.Parse(SortableNumber.Decode(value, NumberKind.Integer), CultureInfo.InvariantCulture);
        }
    }
}
