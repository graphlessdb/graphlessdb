/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Globalization;
using System.Linq;

namespace GraphlessDB.Domain.Graph.Services
{
    /// <summary>
    /// Writes numbers as text that sorts in the same order: a sign, one character for the power of ten, and then the
    /// digits, which are inverted if the number is negative. src/Verification/Numbers.dfy proves that the order is right.
    /// </summary>
    internal static class SortableNumber
    {
        private const int MidCharValue = ushort.MaxValue / 2;

        // Sorts after every inverted character, as -1.5 is less than -1
        private const char EndOfNegativeFraction = '~';

        /// <summary>
        /// Encodes a number, given as text in the invariant culture.
        /// </summary>
        public static string Encode(string number, NumberKind kind)
        {
            var isNegative = number[0] == '-';
            var text = isNegative ? number[1..] : number;
            if (!char.IsAsciiDigit(text[0]))
            {
                throw new ArgumentException("Only finite numbers can be queried", nameof(number));
            }

            var exponentAt = text.IndexOf('E', StringComparison.Ordinal);
            var shift = exponentAt < 0 ? 0 : int.Parse(text[(exponentAt + 1)..], CultureInfo.InvariantCulture);
            var mantissa = exponentAt < 0 ? text : text[..exponentAt];
            var pointAt = mantissa.IndexOf('.', StringComparison.Ordinal);
            var allDigits = mantissa.Replace(".", string.Empty, StringComparison.Ordinal);
            var digits = allDigits.TrimStart('0');
            if (digits.Length == 0)
            {
                return $"2{(char)MidCharValue}0";
            }

            var exponent = (pointAt < 0 ? mantissa.Length : pointAt) - 1 - (allDigits.Length - digits.Length) + shift;
            var laidOut = LayOut(digits, exponent, kind);
            return isNegative
                ? $"1{(char)(MidCharValue - exponent)}{Invert(laidOut)}{(kind == NumberKind.Integer ? string.Empty : EndOfNegativeFraction)}"
                : $"3{(char)(MidCharValue + exponent)}{laidOut}";
        }

        /// <summary>
        /// The number that was encoded, as text in the invariant culture.
        /// </summary>
        public static string Decode(string value, NumberKind kind)
        {
            if (value[0] == '2')
            {
                return "0";
            }

            var isNegative = value[0] == '1';
            var exponent = isNegative ? MidCharValue - value[1] : value[1] - MidCharValue;
            var text = isNegative ? Invert(value[2..].TrimEnd(EndOfNegativeFraction)) : value[2..];
            return string.Create(
                CultureInfo.InvariantCulture,
                $"{(isNegative ? "-" : string.Empty)}{text}{(IsScientific(exponent, kind) ? $"E{exponent}" : string.Empty)}");
        }

        // The layout depends only on the kind and the exponent, so that the digits line up. It is how .NET writes most
        // numbers, but without the exponent, which would sort after a point.
        private static string LayOut(string digits, int exponent, NumberKind kind)
        {
            if (!IsScientific(exponent, kind) && exponent < 0)
            {
                return $"0.{new string('0', -exponent - 1)}{digits}";
            }

            var whole = IsScientific(exponent, kind) ? 1 : exponent + 1;
            return digits.Length <= whole ? digits.PadRight(whole, '0') : $"{digits[..whole]}.{digits[whole..]}";
        }

        private static bool IsScientific(int exponent, NumberKind kind)
        {
            return kind == NumberKind.FloatingPoint && (exponent is < -4 or >= 15);
        }

        private static string Invert(string value)
        {
            return string.Concat(value.Select(c => (char)('0' + '9' + 1 - c)));
        }
    }
}
