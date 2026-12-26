/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Globalization;
using System.Linq;
using System.Numerics;
using GraphlessDB.Domain.Graph.Services;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Tests
{
    [TestClass]
    public sealed class GraphValuesTests
    {
        [TestMethod]
        public void Bug77DifferentMutationsHaveDifferentTokens()
        {
            var start = new string('x', 40);
            var tokens = "12"
                .Select(end => MutationId.Create(start + end))
                .SelectMany(id => Enumerable.Range(0, 12).Select(_ => id.Next()))
                .ToList();
            Assert.AreEqual(24, tokens.Distinct().Count());
            Assert.IsTrue(tokens.All(token => token.Length <= 36));

            // Trying the same mutation again must give the same tokens
            Assert.AreEqual(tokens[0], MutationId.Create(start + "1").Next());
        }

        [TestMethod]
        public void Bug78EveryChildOfACursorIsKept()
        {
            static CursorNode Node(string id)
            {
                return CursorNode.Empty with { HasType = new HasTypeCursor(id, "0", []) };
            }

            static string Show(Cursor cursor, string key)
            {
                return $"{cursor.GetSubTree(key).GetRootNode().HasType!.Subject}({string.Join(",", cursor.GetChildNodeKeys(key).Select(k => Show(cursor, k)))})";
            }

            var cursor = Cursor.Create(Node("root"));
            cursor = cursor.AddChildNode(Node("a"), cursor.GetRootKey(), out var a);
            cursor = cursor.AddChildNode(Node("a1"), a, out _);
            cursor = cursor.AddChildNode(Node("a2"), a, out _);
            cursor = cursor.AddChildNode(Node("b"), cursor.GetRootKey(), out _);

            Assert.AreEqual("a(a1(),a2())", Show(cursor.GetSubTree(a), cursor.GetSubTree(a).GetRootKey()));
            var added = cursor.AddAsParentToRoot(Node("new"));
            Assert.AreEqual("new(root(a(a1(),a2()),b()))", Show(added, added.GetRootKey()));
        }

        [TestMethod]
        [DataRow("a")]
        [DataRow("a#b")]
        [DataRow("#")]
        [DataRow("")]
        public void Bug79IdsAreReadBackAsTheyWereWritten(string id)
        {
            Assert.AreEqual(id, GlobalId.ParseId<string>(GlobalId.Get<string>(id)));
        }

        [TestMethod]
        public void Bug80BlobIsRecognised()
        {
            Assert.IsTrue(HasBlob.IsHasBlob("app", new HasBlob("app", "User", 1).ToString()));
            Assert.IsFalse(HasBlob.IsHasBlob("app", new HasType("app", "User", "id").ToString()));
            Assert.IsFalse(HasBlob.IsHasBlob("app", new HasBlob("app2", "User", 1).ToString()));
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public void Bug81TruncatedConnectionHasMore(bool forward)
        {
            var connection = "abc".Select(v => new RelayEdge<string>($"{v}", $"{v}")).ToConnection();
            var page = forward ? ConnectionArguments.GetFirst(2) : ConnectionArguments.GetLast(2);
            var truncated = connection.Truncate(page);
            Assert.AreEqual(forward, truncated.PageInfo.HasNextPage);
            Assert.AreEqual(!forward, truncated.PageInfo.HasPreviousPage);
        }

        // The numbers are not test data, as MSTest would make -1.0 an integer
        [TestMethod]
        public void Bug82NumbersSortInOrder()
        {
            CheckOrder<short>(short.MinValue, -10, -9, 0, 9, 10, short.MaxValue);
            CheckOrder(int.MinValue, int.MinValue + 1, -10, -9, -1, 0, 1, 9, 10, 999, 1000, int.MaxValue);
            CheckOrder(long.MinValue, long.MinValue + 1, -1000000000000000, -999999999999999, -1, 0, 1, 999999999999999, 1000000000000000, 999999999999999999, 1000000000000000000, long.MaxValue);
            CheckOrder(double.MinValue, -2.5e20, -2e20, -1.5e20, -1e20, -12.5, -12.25, -12, -1.5, -1, -0.5, -double.Epsilon, 0, double.Epsilon, 1e-7, 1.5e-7, 0.5, 1, 1.5, 12, 12.25, 1e20, 1.5e20, 2e20, 2.5e20, double.MaxValue);
            CheckOrder(float.MinValue, -2.5e20f, -2e20f, -1.5f, -1, 0, float.Epsilon, 1e-7f, 1.5e-7f, 1, 1.5f, 1e20f, 1.5e20f, 2e20f, 2.5e20f, float.MaxValue);
            CheckOrder(decimal.MinValue, -1.5m, -1, 0, 0.0000001m, 0.00000015m, 1, 1.5m, decimal.MaxValue - 1, decimal.MaxValue);
        }

        // Verification/Numbers.dfy proves this of the text, and this checks that the text is what SortableNumber writes
        [TestMethod]
        public void RandomNumbersSortInOrder()
        {
            var random = new Random(82);
            CheckOrder(Create(() => (short)random.Next(short.MinValue, short.MaxValue)));
            CheckOrder(Create(() => random.Next(int.MinValue, int.MaxValue) >> random.Next(31)));
            CheckOrder(Create(() => random.NextInt64(long.MinValue, long.MaxValue) >> random.Next(63)));
            CheckOrder(Create(() => BitConverter.Int32BitsToSingle(random.Next(int.MinValue, int.MaxValue))).Where(float.IsFinite).ToArray());
            CheckOrder(Create(() => BitConverter.Int64BitsToDouble(random.NextInt64(long.MinValue, long.MaxValue))).Where(double.IsFinite).ToArray());
            CheckOrder(Create(() => random.Next(-300, 300) * Math.Pow(10, random.Next(-22, 22))));
            CheckOrder(Create(() => (float)(random.Next(-300, 300) * Math.Pow(10, random.Next(-12, 22)))));
            CheckOrder(Create(() => new decimal(random.Next(), random.Next() >> random.Next(31), random.Next() >> random.Next(31), random.Next(2) == 0, (byte)random.Next(29))));

            static T[] Create<T>(Func<T> next)
            {
                return Enumerable.Range(0, 5000).Select(_ => next()).Distinct().Order().ToArray();
            }
        }

        // Each language writes some of these differently, and the same text must be stored whichever it is
        [TestMethod]
        [DataRow("en-US")]
        [DataRow("de-DE")]
        [DataRow("sv-SE")]
        [DataRow("ar-SA")]
        public void Bug154EveryValueSortsInOrderInEveryLanguage(string language)
        {
            var before = CultureInfo.CurrentCulture;
            try
            {
                CultureInfo.CurrentCulture = new CultureInfo(language);
                var start = new DateTimeOffset(2024, 1, 31, 23, 0, 0, TimeSpan.Zero);
                CheckText(start, start.AddHours(2).ToOffset(TimeSpan.FromHours(-8)), start.AddDays(300), start.AddYears(10));
                CheckText(new DateOnly(2024, 1, 31), new DateOnly(2024, 2, 1), new DateOnly(2024, 11, 1), new DateOnly(2025, 1, 1));
                CheckText(new TimeOnly(1, 30), new TimeOnly(9, 0), new TimeOnly(10, 0), new TimeOnly(13, 0), new TimeOnly(13, 0, 0, 1));
                CheckText(TimeSpan.FromDays(-10), TimeSpan.FromDays(-9), TimeSpan.Zero, TimeSpan.FromHours(23), TimeSpan.FromDays(9), TimeSpan.FromDays(10));
                CheckText<sbyte>(-100, -9, 0, 9, 10);
                CheckText<byte>(0, 9, 10, 200);
                CheckText<ushort>(0, 9, 10, 60000);
                CheckText(0u, 9u, 10u, uint.MaxValue);
                CheckText(0ul, 9ul, 10ul, ulong.MaxValue);
                CheckText<Int128>(-10, -9, 0, 9, 10);
                CheckText<UInt128>(0, 9, 10);
                CheckText<BigInteger>(-10, -9, 0, 9, 10, BigInteger.Pow(10, 40));
                CheckText((Half)(-1.5), (Half)(-1), (Half)0, (Half)0.5, (Half)9, (Half)10);
            }
            finally
            {
                CultureInfo.CurrentCulture = before;
            }

            static void CheckText<T>(params T[] values)
            {
                var service = new GraphSerializationService();
                var stored = values.Select(v => service.GetPropertyAsString(v)).ToList();
                CollectionAssert.AreEqual(stored.Distinct().Order(StringComparer.Ordinal).ToList(), stored, $"{typeof(T).Name}: {string.Join(", ", stored)}");
                using var _ = new InvariantLanguage();
                CollectionAssert.AreEqual(values.Select(v => service.GetPropertyAsString(v)).ToList(), stored, typeof(T).Name);
            }
        }

        private sealed class InvariantLanguage : IDisposable
        {
            private readonly CultureInfo _before = CultureInfo.CurrentCulture;

            public InvariantLanguage()
            {
                CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
            }

            public void Dispose()
            {
                CultureInfo.CurrentCulture = _before;
            }
        }

        // Changing how a number is stored means that rows already stored are not found
        [TestMethod]
        [DataRow(0.0, 0, "2", "0")]
        [DataRow(1.5, 0, "3", "1.5")]
        [DataRow(12345678901.25, 10, "3", "12345678901.25")]
        [DataRow(0.0005, -4, "3", "0.0005")]
        public void OrdinaryNumbersAreStoredAsTheyWere(double value, int exponent, string sign, string digits)
        {
            Assert.AreEqual($"{sign}{(char)(short.MaxValue + exponent)}{digits}", SortableDoubleString.ToString(value));
        }

        [TestMethod]
        public void NumbersThatAreNotFiniteAreRefused()
        {
            foreach (var value in new[] { double.NaN, double.PositiveInfinity, double.NegativeInfinity })
            {
                Assert.ThrowsException<ArgumentException>(() => SortableDoubleString.ToString(value));
                Assert.ThrowsException<ArgumentException>(() => SortableSingleString.ToString((float)value));
            }
        }

        // Verification/KeyText.dfy proves that they can be read back
        [TestMethod]
        public void RandomKeysAreReadBackAsTheyWereWritten()
        {
            var random = new Random(70);
            string Text(string characters, int min)
            {
                return new([.. Enumerable.Range(0, random.Next(min, 5)).Select(_ => characters[random.Next(characters.Length)])]);
            }

            for (var i = 0; i < 2000; i++)
            {
                var (graph, type, edge, name) = (Text("ab", 1), Text("ab", 1), Text("ab", 1), Text("ab", 1));
                var (id, other, value) = (Text("ab-", 1), Text("ab-", 1), Text("ab# ~", 0));
                Check(new HasType(graph, type, id).ToString(), HasType.Parse);
                Check(new HasProp(graph, type, name, value, id).ToString(), HasProp.Parse);
                Check(new HasInEdge(graph, type, edge, id, other).ToString(), HasInEdge.Parse);
                Check(new HasOutEdge(graph, type, edge, id, other).ToString(), HasOutEdge.Parse);
                Check(new HasInEdgeProp(graph, type, edge, name, value, id, other).ToString(), HasInEdgeProp.Parse);
                Check(new HasOutEdgeProp(graph, type, edge, name, value, id, other).ToString(), HasOutEdgeProp.Parse);
                Assert.AreEqual(value, HasProp.Parse(new HasProp(graph, type, name, value, id).ToString()).PropertyValue);
                Assert.AreEqual(value, HasInEdgeProp.Parse(new HasInEdgeProp(graph, type, edge, name, value, id, other).ToString()).PropertyValue);
                Assert.AreEqual(value, HasOutEdgeProp.Parse(new HasOutEdgeProp(graph, type, edge, name, value, id, other).ToString()).PropertyValue);
            }

            static void Check(string key, Func<string, object> parse)
            {
                Assert.AreEqual(key, parse(key).ToString());
            }
        }

        private static void CheckOrder<T>(params T[] values)
            where T : notnull
        {
            var service = new GraphSerializationService();
            var stored = values.Select(v => new HasProp("app", "Node", "Prop", service.GetPropertyAsString(v), "id").ToString()).ToList();
            var wrong = Enumerable
                .Range(1, stored.Count - 1)
                .Where(i => string.CompareOrdinal(stored[i - 1], stored[i]) >= 0)
                .Select(i => string.Create(CultureInfo.InvariantCulture, $"{values[i - 1]} and {values[i]}"));
            Assert.AreEqual(string.Empty, string.Join(", ", wrong), typeof(T).Name);

            var readBack = values.Select(v => Read(v, service.GetPropertyAsString(v)));
            Assert.IsTrue(values.Cast<object>().SequenceEqual(readBack), typeof(T).Name);
        }

        private static object Read(object value, string text)
        {
            return value switch
            {
                short => SortableInt16String.ToInt16(text),
                int => SortableInt32String.ToInt32(text),
                long => SortableInt64String.ToInt64(text),
                float => SortableSingleString.ToSingle(text),
                double => SortableDoubleString.ToDouble(text),
                _ => SortableDecimalString.ToDecimal(text),
            };
        }
    }
}
