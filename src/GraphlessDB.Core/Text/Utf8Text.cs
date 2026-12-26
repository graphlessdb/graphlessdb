using System;
using System.Collections.Generic;
using System.Text;
using TextDecisions = GraphlessDB.Verified.TextDecision.__default;

namespace GraphlessDB.Text
{
    public static class Utf8Text
    {
        public static readonly IComparer<string> Comparer = Comparer<string>.Create(Compare);

        public static string ToWellFormed(string value)
        {
            return value.AsSpan().IndexOfAnyInRange('\ud800', '\udfff') < 0
                ? value
                : Encoding.UTF8.GetString(Encoding.UTF8.GetBytes(value));
        }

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
