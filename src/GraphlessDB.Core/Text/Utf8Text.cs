/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Text;
using TextDecisions = GraphlessDB.Verified.TextDecision.__default;

namespace GraphlessDB.Text
{
    /// <summary>
    /// Text as DynamoDB sees it, which is UTF-8 and sorted by its bytes.
    /// </summary>
    public static class Utf8Text
    {
        /// <summary>
        /// Sorts as the UTF-8 bytes would. The usual ordinal comparison does not, for characters from U+10000, which .NET
        /// writes as two units that are less than U+E000. src/Verification/KeyText.dfy proves that this puts them right.
        /// </summary>
        public static readonly IComparer<string> Comparer = Comparer<string>.Create(Compare);

        /// <summary>
        /// The text with any half of a character replaced by U+FFFD, as happens when it is sent to DynamoDB.
        /// </summary>
        public static string ToWellFormed(string value)
        {
            return value.AsSpan().IndexOfAnyInRange('\ud800', '\udfff') < 0
                ? value
                : Encoding.UTF8.GetString(Encoding.UTF8.GetBytes(value));
        }

        /// <summary>
        /// The first part of the text, up to a length, without splitting a character.
        /// </summary>
        public static string Truncate(string value, int length)
        {
            return value[..TextDecisions.CutAt(value.Length, length, value.Length >= length && char.IsHighSurrogate(value[length - 1]))];
        }

        private static int Compare(string? a, string? b)
        {
            if (a == null || b == null)
            {
                return string.CompareOrdinal(a, b);
            }

            var same = a.AsSpan().CommonPrefixLength(b);
            return TextDecisions.CompareText(a.Length, b.Length, same, UnitAt(a, same), UnitAt(b, same));
        }

        private static ushort UnitAt(string text, int index)
        {
            return index < text.Length ? text[index] : default;
        }
    }
}
