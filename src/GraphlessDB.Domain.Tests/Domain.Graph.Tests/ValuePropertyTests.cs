using System;
using System.Globalization;
using System.Numerics;
using CsCheck;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Text;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Tests
{
    [TestClass]
    public sealed class ValuePropertyTests
    {
        private const int Iterations = 5000;

        private static readonly Gen<string> s_language = Gen.OneOf("en-US", "de-DE", "sv-SE", "ar-SA");
        private static readonly Gen<string> s_text = Gen.String[Gen.Char['a', 'c'], 0, 2];

        [TestMethod]
        public void WholeNumbersSortAsTheirTextDoes()
        {
            CheckText(Gen.SByte);
            CheckText(Gen.Byte);
            CheckText(Gen.Short);
            CheckText(Gen.UShort);
            CheckText(Gen.Int);
            CheckText(Gen.UInt);
            CheckText(Gen.Long);
            CheckText(Gen.ULong);
            CheckText(Gen.Int128);
            CheckText(Gen.UInt128);
            CheckText(Gen.Long.Select(Gen.Int[0, 60], (n, power) => n * BigInteger.Pow(10, power)));
        }

        [TestMethod]
        public void FractionsSortAsTheirTextDoes()
        {
            CheckText(Gen.Float.Where(float.IsFinite));
            CheckText(Gen.Double.Where(double.IsFinite));
            CheckText(Gen.Float.Where(float.IsFinite).Select(n => (Half)n).Where(Half.IsFinite));
            CheckText(Decimals(Gen.Int[0, int.MaxValue], 28), IsOneNumberWrittenTwoWays);
            CheckText(Decimals(Gen.Int[0, 200], 3), IsOneNumberWrittenTwoWays);
        }

        [TestMethod]
        public void TimesSortAsTheirTextDoes()
        {
            CheckText(Gen.DateTime);
            CheckText(Gen.DateTimeOffset);
            CheckText(Gen.DateOnly);
            CheckText(Gen.TimeOnly);
            CheckText(Gen.TimeSpan);
        }

        [TestMethod]
        public void KeysAreInOrder()
        {
            CheckOrder(s_text.Select(s_text, s_text, (type, i, o) => new EdgeKey(type, i, o)));
            CheckOrder(s_text.Select(s_text, (s, p) => new RDFTripleKey(s, p)));
            CheckOrder(s_text.Select(s_text, s_text, (s, p, partition) => new RDFTripleKeyWithPartition(s, p, partition)));
        }

        private static Gen<decimal> Decimals(Gen<int> digits, int maxScale)
        {
            return digits.Select(Gen.Bool, Gen.Int[0, maxScale], (n, isNegative, scale) => new decimal(n, 0, 0, isNegative, (byte)scale));
        }

        private static bool IsOneNumberWrittenTwoWays(decimal a, decimal b)
        {
            return a == b && a.Scale != b.Scale;
        }

        private static void CheckText<T>(Gen<T> values, Func<T, T, bool>? isKnownLimit = null)
            where T : IComparable<T>
        {
            var service = new GraphSerializationService();
            values.Select(values, s_language).Sample(
                (a, b, language) =>
                {
                    var (first, second) = (InLanguage(language, () => Row(a)), InLanguage(language, () => Row(b)));
                    Assert.AreEqual(InLanguage(string.Empty, () => Row(a)), first);
                    Assert.IsTrue(isKnownLimit?.Invoke(a, b) == true || Math.Sign(a.CompareTo(b)) == Math.Sign(Utf8Text.Comparer.Compare(first, second)), $"{first} and {second}");
                },
                iter: Iterations,
                print: v => string.Create(CultureInfo.InvariantCulture, $"{typeof(T).Name} {v.Item1} and {v.Item2} in {v.Item3}"));

            string Row(T value)
            {
                return new HasProp("app", "Node", "Prop", service.GetPropertyAsString(value), "id").ToString();
            }
        }

        private static void CheckOrder<T>(Gen<T> keys)
            where T : class, IComparable<T>, IEquatable<T>
        {
            keys.Select(keys, keys).Sample(
                (a, b, c) =>
                {
                    Assert.IsTrue(a.CompareTo(null) > 0, "Everything sorts after null");
                    Assert.AreEqual(Math.Sign(a.CompareTo(b)), -Math.Sign(b.CompareTo(a)), "The order does not depend on which is asked");
                    Assert.AreEqual(a.Equals(b), a.CompareTo(b) == 0, "Only equal keys sort the same");
                    Assert.IsTrue(!a.Equals(b) || a.GetHashCode() == b.GetHashCode(), "Equal keys have equal hashes");
                    Assert.IsTrue(a.CompareTo(b) > 0 || b.CompareTo(c) > 0 || a.CompareTo(c) <= 0, "The order carries over");
                },
                iter: Iterations);
        }

        private static string InLanguage(string language, Func<string> write)
        {
            var before = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(language);
                return write();
            }
            finally
            {
                CultureInfo.CurrentCulture = before;
            }
        }
    }
}
