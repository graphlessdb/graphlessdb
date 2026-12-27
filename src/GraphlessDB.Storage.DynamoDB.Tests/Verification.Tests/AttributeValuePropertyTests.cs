using System;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using Amazon.DynamoDBv2.Model;
using CsCheck;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    [UnconditionalSuppressMessage("RequiresUnreferencedCodeAttribute", "IL2026", Justification = "The tests are not trimmed.")]
    public sealed class AttributeValuePropertyTests
    {
        private const int Iterations = 5000;

        private static readonly JsonSerializerOptions s_options = new() { Converters = { new AttributeValueConverter() } };
        private static readonly Gen<string> s_text = Gen.String[Gen.Char['\0', '\u00ff'], 0, 4];
        private static readonly Gen<string> s_number = Gen.Long.Select(n => n.ToString(CultureInfo.InvariantCulture));
        private static readonly Gen<MemoryStream> s_bytes = Gen.Byte.Array[0, 4].Select(b => new MemoryStream(b));

        [TestMethod]
        public void AttributeValuesSurviveBeingMadeImmutable()
        {
            Values(3).Sample(
                value => IsSame(value, ImmutableAttributeValue.Create(value).ToAttributeValue()),
                iter: Iterations,
                print: Print);
        }

        [TestMethod]
        public void AttributeValuesSurviveBeingStoredAsJson()
        {
            Values(3).Sample(
                value => IsSame(value, JsonSerializer.Deserialize<AttributeValue>(JsonSerializer.Serialize(value, s_options), s_options)!),
                iter: Iterations,
                print: Print);
        }

        [TestMethod]
        public void ImmutableAttributeValuesAreEqualOnlyIfTheyAreTheSame()
        {
            Values(1).Select(Values(1)).Sample(
                (a, b) =>
                {
                    var (first, second) = (ImmutableAttributeValue.Create(a), ImmutableAttributeValue.Create(b));
                    Assert.AreEqual(IsSame(a, b), first.Equals(second));
                    Assert.IsTrue(!first.Equals(second) || first.GetHashCode() == second.GetHashCode());
                },
                iter: Iterations,
                print: v => $"{Print(v.Item1)} and {Print(v.Item2)}");
        }

        [TestMethod]
        public void MapsAreEqualInAnyOrder()
        {
            var names = s_text.Array[0, 4].Select(n => n.Distinct().ToArray());
            names.SelectMany(n => Gen.Shuffle(n).Select(shuffled => (Names: n, Shuffled: shuffled))).Sample(
                v =>
                {
                    var (first, second) = (Map(v.Names), Map(v.Shuffled));
                    Assert.AreEqual(first, second);
                    Assert.AreEqual(first.GetHashCode(), second.GetHashCode());
                },
                iter: Iterations,
                print: v => $"{JsonSerializer.Serialize(v.Names)} and {JsonSerializer.Serialize(v.Shuffled)}");

            static ImmutableAttributeValue Map(string[] names)
            {
                return ImmutableAttributeValue.Create(new AttributeValue { M = names.ToDictionary(n => n, n => new AttributeValue(n)), IsMSet = true });
            }
        }

        private static Gen<AttributeValue> Values(int depth)
        {
            var simple = Gen.OneOf(
                s_text.Select(t => new AttributeValue { S = t }),
                s_number.Select(n => new AttributeValue { N = n }),
                Gen.Bool.Select(b => new AttributeValue { BOOL = b }),
                Gen.Const(() => new AttributeValue { NULL = true }),
                s_bytes.Select(b => new AttributeValue { B = b }),
                s_text.List[1, 3].Select(t => new AttributeValue { SS = t }),
                s_number.List[1, 3].Select(n => new AttributeValue { NS = n }),
                s_bytes.List[1, 3].Select(b => new AttributeValue { BS = b }));
            if (depth == 0)
            {
                return simple;
            }

            var inner = Values(depth - 1);
            return Gen.OneOf(
                simple,
                inner.List[0, 3].Select(l => new AttributeValue { L = l, IsLSet = true }),
                s_text.Dictionary(inner)[0, 3].Select(m => new AttributeValue { M = m, IsMSet = true }));
        }

        private static bool IsSame(AttributeValue a, AttributeValue b)
        {
            return a.S == b.S
                && a.N == b.N
                && (a.IsBOOLSet, a.BOOL, a.NULL, a.IsLSet, a.IsMSet) == (b.IsBOOLSet, b.BOOL, b.NULL, b.IsLSet, b.IsMSet)
                && IsSameBytes(a.B, b.B)
                && a.SS.SequenceEqual(b.SS)
                && a.NS.SequenceEqual(b.NS)
                && a.BS.Count == b.BS.Count
                && a.BS.Zip(b.BS).All(p => IsSameBytes(p.First, p.Second))
                && a.L.Count == b.L.Count
                && a.L.Zip(b.L).All(p => IsSame(p.First, p.Second))
                && a.M.Count == b.M.Count
                && a.M.All(p => b.M.TryGetValue(p.Key, out var other) && IsSame(p.Value, other));
        }

        private static bool IsSameBytes(MemoryStream? a, MemoryStream? b)
        {
            return a == null || b == null ? a == b : a.ToArray().AsSpan().SequenceEqual(b.ToArray());
        }

        private static string Print(AttributeValue value)
        {
            return JsonSerializer.Serialize(value, s_options);
        }
    }
}
