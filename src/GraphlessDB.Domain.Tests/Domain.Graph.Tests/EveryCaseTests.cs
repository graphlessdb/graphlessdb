/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Numerics;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Tests;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Tests
{
    /// <summary>
    /// Every case of the files that src/Verification/LEDGER.csv says are tested. They make no requests, and the
    /// decisions that they make are proved.
    /// </summary>
    [TestClass]
    public sealed class EveryCaseTests
    {
        private static readonly DateTime s_day1 = new(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        private static readonly DateTime s_day2 = s_day1.AddTicks(1);

        // --- Predicates ---

        private static readonly string[] s_bad = [null!, "", "  ", "a#b"];

        [TestMethod]
        public void EveryPredicateIsWrittenAndReadBack()
        {
            CheckPredicate(["app", "User", "id"], p => new HasType(p[0], p[1], p[2]), "app#type#User#id",
                HasType.IsPredicate, HasType.Parse, v => [v.GraphName, v.TypeName, v.Subject], -1);
            CheckPredicate(["app", "User", "Name", "v", "id"], p => new HasProp(p[0], p[1], p[2], p[3], p[4]), "app#prop#User#Name#v#id",
                HasProp.IsPredicate, HasProp.Parse, v => [v.GraphName, v.TypeName, v.PropertyName, v.PropertyValue, v.Subject], 3);
            CheckPredicate(["app", "User", "Likes", "in", "out"], p => new HasInEdge(p[0], p[1], p[2], p[3], p[4]), "app#in#User#Likes#in#out",
                HasInEdge.IsPredicate, HasInEdge.Parse, v => [v.GraphName, v.NodeInTypeName, v.EdgeTypeName, v.NodeInId, v.NodeOutId], -1);
            CheckPredicate(["app", "User", "Likes", "in", "out"], p => new HasOutEdge(p[0], p[1], p[2], p[3], p[4]), "app#out#User#Likes#in#out",
                HasOutEdge.IsPredicate, HasOutEdge.Parse, v => [v.GraphName, v.NodeOutTypeName, v.EdgeTypeName, v.NodeInId, v.NodeOutId], -1);
            CheckPredicate(["app", "User", "Likes", "At", "v", "in", "out"], p => new HasInEdgeProp(p[0], p[1], p[2], p[3], p[4], p[5], p[6]), "app#inProp#User#Likes#At#v#in#out",
                HasInEdgeProp.IsPredicate, HasInEdgeProp.Parse, v => [v.GraphName, v.NodeInTypeName, v.EdgeTypeName, v.PropertyName, v.PropertyValue, v.NodeInId, v.NodeOutId], 4);
            CheckPredicate(["app", "User", "Likes", "At", "v", "in", "out"], p => new HasOutEdgeProp(p[0], p[1], p[2], p[3], p[4], p[5], p[6]), "app#outProp#User#Likes#At#v#in#out",
                HasOutEdgeProp.IsPredicate, HasOutEdgeProp.Parse, v => [v.GraphName, v.NodeOutTypeName, v.EdgeTypeName, v.PropertyName, v.PropertyValue, v.NodeInId, v.NodeOutId], 4);
            CheckPredicate(["app", "User"], p => new HasBlob(p[0], p[1], 12), "app#blob#User#12",
                null, HasBlob.Parse, v => [v.GraphName, v.TypeName], -1);
            Assert.ThrowsException<ArgumentException>(() => new HasProp("app", "User", "Name", null!, "id"));
            Assert.AreEqual(12, HasBlob.Parse("app#blob#User#12").Version);
            Assert.ThrowsException<FormatException>(() => HasBlob.Parse("app#blob#User#x"));

            const string Times = "#2024-01-02 03:04:05.0000000Z#2024-01-02 03:04:05.0000001Z";
            CheckPredicate(["app", "User", "Likes", "in", "out"], p => new HadInEdge(p[0], p[1], p[2], p[3], p[4], s_day1, s_day2), "app#hadIn#User#Likes#in#out" + Times,
                null, null, v => [v.GraphName, v.NodeInTypeName, v.EdgeTypeName, v.NodeInId, v.NodeOutId, $"{v.CreatedAt.Ticks} {v.DeletedAt.Ticks}"], -1, $"{s_day1.Ticks} {s_day2.Ticks}");
            CheckPredicate(["app", "User", "Likes", "in", "out"], p => new HadOutEdge(p[0], p[1], p[2], p[3], p[4], s_day1, s_day2), "app#hadOut#User#Likes#in#out" + Times,
                null, null, v => [v.GraphName, v.NodeOutTypeName, v.EdgeTypeName, v.NodeInId, v.NodeOutId, $"{v.CreatedAt.Ticks} {v.DeletedAt.Ticks}"], -1, $"{s_day1.Ticks} {s_day2.Ticks}");
        }

        // value: which part is the value of a property, and can be anything
        private static void CheckPredicate<T>(
            string[] parts, Func<string[], T> create, string text, Func<string, bool>? isPredicate, Func<string, T>? parse, Func<T, string[]> read, int value, params string[] others)
            where T : IPredicate
        {
            Assert.AreEqual(text, create(parts).ToString());
            CollectionAssert.AreEqual(parts.Concat(others).ToArray(), read(create(parts)), text);
            for (var i = 0; i < parts.Length; i++)
            {
                foreach (var bad in s_bad)
                {
                    var changed = parts.ToArray();
                    changed[i] = bad;
                    if (i != value)
                    {
                        Assert.ThrowsException<ArgumentException>(() => create(changed), $"{text}, part {i} is {bad}");
                    }
                    else if (bad != null)
                    {
                        CollectionAssert.AreEqual(changed, read(parse!(create(changed).ToString()!)));
                    }
                }
            }

            if (parse == null)
            {
                return;
            }

            // Too few parts, too many, and the name of another kind
            CollectionAssert.AreEqual(parts, read(parse(text)));
            var all = text.Split('#');
            string[] wrong = [string.Join('#', all[..^1]), text.Replace($"#{all[1]}#", "#other#", StringComparison.Ordinal), "", "#"];
            foreach (var other in value < 0 ? [.. wrong, text + "#more"] : wrong)
            {
                Assert.IsFalse(isPredicate?.Invoke(other) ?? false, other);
                Assert.IsTrue(Throws(() => parse(other)), other);
            }

            Assert.IsTrue(isPredicate?.Invoke(text) ?? true);
        }

        private static bool Throws(Action action)
        {
            try
            {
                action();
                return false;
            }
            catch (Exception e) when (e is ArgumentException or GraphlessDBOperationException)
            {
                return true;
            }
        }

        [TestMethod]
        public void EveryPrefixIsTheStartOfWhatItFinds()
        {
            Assert.AreEqual("app#type#", HasType.ByGraphName("app"));
            Assert.AreEqual("app#type#User#", HasType.ByType("app", "User"));
            Assert.AreEqual("app#prop#User#", HasProp.PropertiesByType("app", "User"));
            Assert.AreEqual("app#prop#User#Name#", HasProp.PropertiesByTypeAndPropertyName("app", "User", "Name"));
            Assert.AreEqual("app#prop#User#Name#v", HasProp.PropertiesByTypePropertyNameAndValue("app", "User", "Name", "v"));
            Assert.AreEqual("app#in#User#", HasInEdge.EdgesByTypeNodeInType("app", "User"));
            Assert.AreEqual("app#in#User#Likes#", HasInEdge.EdgesByTypeNodeInTypeAndEdgeType("app", "User", "Likes"));
            Assert.AreEqual("app#out#User#", HasOutEdge.EdgesByTypeNodeOutType("app", "User"));
            Assert.AreEqual("app#out#User#Likes#", HasOutEdge.EdgesByTypeNodeOutTypeAndEdgeType("app", "User", "Likes"));
            Assert.AreEqual("app#inProp#User#Likes#", HasInEdgeProp.EdgesByTypeNodeInTypeAndEdgeType("app", "User", "Likes"));
            Assert.AreEqual("app#inProp#User#Likes#At#", HasInEdgeProp.EdgesByTypeNodeInTypeEdgeTypeAndPropertyName("app", "User", "Likes", "At"));
            Assert.AreEqual("app#outProp#User#Likes#", HasOutEdgeProp.EdgesByTypeNodeOutTypeAndEdgeType("app", "User", "Likes"));
            Assert.AreEqual("app#outProp#User#Likes#At#", HasOutEdgeProp.EdgesByTypeNodeOutTypeEdgeTypeAndPropertyName("app", "User", "Likes", "At"));
            foreach (var (op, end) in new[] { (PropertyOperator.Equals, "#"), (PropertyOperator.StartsWith, "") })
            {
                Assert.AreEqual("app#inProp#User#Likes#At#v" + end, HasInEdgeProp.EdgesByTypeNodeInTypeEdgeTypeAndPropertyNameAndBeginsWithValue("app", "User", "Likes", "At", op, "v"));
                Assert.AreEqual("app#outProp#User#Likes#At#v" + end, HasOutEdgeProp.EdgesByTypeNodeOutTypeEdgeTypeAndPropertyNameAndBeginsWithValue("app", "User", "Likes", "At", op, "v"));
            }

            Assert.AreEqual("app#blob#User#", HasBlob.IsHasBlobWithType("app", "User"));
            Assert.IsTrue(HasBlob.IsHasBlob("app", "app#blob#User#1"));
            Assert.IsFalse(HasBlob.IsHasBlob("app", "app#type#User#1"));
            Assert.IsFalse(HasBlob.IsHasBlob("app", "app2#blob#User#1"));
        }

        // --- Ids and keys ---

        [TestMethod]
        public void EveryIdIsWrittenAndReadBackOrRefused()
        {
            foreach (var id in new[] { "", "1", "a#b", "#", "\u00e9\U0001F600" })
            {
                var text = GlobalId.Get<User>(id);
                Assert.AreEqual(Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes($"User#{id}")), text);
                Assert.AreEqual(new GlobalId("User", id), GlobalId.Parse(text));
                Assert.AreEqual(id, GlobalId.ParseId<User>(text));
                Assert.ThrowsException<ArgumentException>(() => GlobalId.ParseId<Car>(text));
            }

            Assert.ThrowsException<ArgumentException>(() => GlobalId.Parse(Convert.ToBase64String("User"u8)));
            Assert.ThrowsException<FormatException>(() => GlobalId.Parse("not base 64"));
        }

        [TestMethod]
        public void EveryPartOfAnEdgeKeyIsComparedInTurn()
        {
            var keys = (from t in "AB" from i in "ab" from o in "xy" select new EdgeKey($"{t}", $"{i}", $"{o}")).ToList();
            for (var i = 0; i < keys.Count; i++)
            {
                for (var j = 0; j < keys.Count; j++)
                {
                    // Another with the same parts
                    var (a, b) = (keys[i], new EdgeKey(keys[j].TypeName, keys[j].InId, keys[j].OutId));
                    Assert.AreEqual(Math.Sign(i - j), Math.Sign(a.CompareTo(b)), $"{a} and {b}");
                    bool[] expected = [i < j, i > j, i <= j, i >= j, i == j, i != j];
                    bool[] actual = [a < b, a > b, a <= b, a >= b, a == b, a != b];
                    CollectionAssert.AreEqual(expected, actual, $"{a} and {b}");
                    Assert.AreEqual((i == j, i == j), (a.Equals(b), a.Equals((object)b)));
                    Assert.IsTrue(i != j || a.GetHashCode() == b.GetHashCode());
                }
            }

            EdgeKey? none = null;
            var key = keys[0];
            Assert.AreEqual("A#a#x", key.ToString());
            Assert.AreEqual(1, key.CompareTo(none));
            Assert.AreEqual((false, false, false), (key.Equals(none), key.Equals((object?)none), key.Equals("A#a#x")));
            Assert.AreEqual((false, false, true), (key == none, none == key, none == default));
            Assert.AreEqual((true, true, false), (key != none, none != key, none != default));
        }

        [TestMethod]
        public void EveryKindOfEntityHasAKey()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            Assert.AreEqual(a.Id, a.ToKey());
            Assert.AreEqual($"UserLikesUserEdge#{a.Id}#{b.Id}", UserLikesUserEdge.New(a, b).ToKey());
            Assert.ThrowsException<NotSupportedException>(() => new OtherEntity().ToKey());
        }

        private sealed record OtherEntity() : IEntity(s_day1, s_day1, s_day1);

        [TestMethod]
        public void EveryVersionedKeyIsKeptOrRefused()
        {
            var key = new VersionedNodeKey("id", 0);
            Assert.AreEqual(("id", 0), (key.Id, key.Version));
            Assert.AreEqual(3, new VersionedNodeKey("id", 3).Version);
            foreach (var bad in new[] { null!, "", " " })
            {
                Assert.ThrowsException<ArgumentException>(() => new VersionedNodeKey(bad, 1));
            }

            Assert.ThrowsException<ArgumentOutOfRangeException>(() => new VersionedNodeKey("id", -1));
        }

        [TestMethod]
        public void EveryMutationTokenFitsAndIsDifferent()
        {
            // 0- and 34 characters is the most that fits
            foreach (var length in new[] { 0, 1, 33, 34, 35, 36, 80 })
            {
                var text = new string('x', length);
                var id = MutationId.Create(text);
                var tokens = Enumerable.Range(0, 11).Select(_ => id.Next()).ToList();
                for (var i = 0; i < tokens.Count; i++)
                {
                    var plain = $"{i}-{text}";
                    Assert.IsTrue(tokens[i].Length <= 36);
                    Assert.AreEqual(plain.Length <= 36, tokens[i] == plain, tokens[i]);
                    Assert.IsTrue(tokens[i].StartsWith($"{i}-", StringComparison.Ordinal));
                }

                Assert.AreNotEqual(tokens[10], Enumerable.Range(0, 11).Select(_ => _).Aggregate((Id: MutationId.Create(text + "y"), Token: ""), (s, _) => (s.Id, s.Id.Next())).Token);
            }

            Assert.AreEqual("0-" + Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(new string('x', 35))))[..34], MutationId.Create(new string('x', 35)).Next());
        }

        [TestMethod]
        public void EveryChangeToANodeRaisesItsVersion()
        {
            var node = NewUser("a") with { Version = new VersionDetail(4, 7), UpdatedAt = s_day1 };
            var before = DateTime.UtcNow;
            var updated = node.Update();
            Assert.IsTrue(updated.UpdatedAt >= before && updated.UpdatedAt <= DateTime.UtcNow);
            Assert.AreEqual(node with { Version = new VersionDetail(5, 7), UpdatedAt = updated.UpdatedAt }, updated);
            var deleted = node.Delete();
            Assert.IsTrue(deleted.DeletedAt >= before && deleted.DeletedAt <= DateTime.UtcNow);
            Assert.AreEqual(node with { Version = new VersionDetail(5, 7), DeletedAt = deleted.DeletedAt }, deleted);
        }

        // --- Partitions, numbers and values ---

        // Worked out separately, as rows would not be found if a node's partition changed
        [TestMethod]
        [DataRow("", 757602046)]
        [DataRow("a", -842352707)]
        [DataRow("ab", 938310215)]
        [DataRow("abc", -320589142)]
        [DataRow("VXNlciMx", -1833377069)]
        [DataRow("VXNlciMxMjM0", -892016331)]
        [DataRow("\u00e9#\U0001F600", 1868250255)]
        [DataRow("xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", -328054826)]
        public void EveryIdStaysInItsPartition(string id, int hash)
        {
            foreach (var count in new[] { 1, 3, 10, int.MaxValue })
            {
                var expected = (Math.Abs((long)hash) % count).ToString(CultureInfo.InvariantCulture);
                Assert.AreEqual(expected, new GraphPartitionService(new Settings(count)).GetPartition(id));
            }
        }

        [TestMethod]
        public void EveryTypeOfValueIsWritten()
        {
            var service = new GraphSerializationService();
            static string Number(string text, int exponent, char sign = '3')
            {
                return $"{sign}{(char)(32767 + exponent)}{text}";
            }

            Assert.AreEqual(Number(s_day1.Ticks.ToString(CultureInfo.InvariantCulture), 17), service.GetPropertyAsString(s_day1));
            Assert.AreEqual(Number("12", 1), service.GetPropertyAsString((short)12));
            Assert.AreEqual(Number("12", 1), service.GetPropertyAsString(12));
            Assert.AreEqual(Number("12", 1), service.GetPropertyAsString(12L));
            Assert.AreEqual(Number("1.5", 0), service.GetPropertyAsString(1.5f));
            Assert.AreEqual(Number("1.5", 0), service.GetPropertyAsString(1.5));
            Assert.AreEqual(Number("1.50", 0), service.GetPropertyAsString(1.50m));
            foreach (var twelve in new object[] { (sbyte)12, (byte)12, (ushort)12, 12u, 12ul, (Int128)12, (UInt128)12, new BigInteger(12) })
            {
                Assert.AreEqual(Number("12", 1), service.GetPropertyAsString(twelve), twelve.GetType().Name);
            }

            Assert.AreEqual(Number("1.5", 0), service.GetPropertyAsString((Half)1.5));
            Assert.AreEqual(Number("600000000", 8), service.GetPropertyAsString(TimeSpan.FromMinutes(1)));
            Assert.AreEqual(service.GetPropertyAsString(s_day1), service.GetPropertyAsString(new DateTimeOffset(s_day1.AddHours(2).Ticks, TimeSpan.FromHours(2))));
            Assert.AreEqual("2024-01-02", service.GetPropertyAsString(new DateOnly(2024, 1, 2)));
            Assert.AreEqual("13:04:05.0060000", service.GetPropertyAsString(new TimeOnly(13, 4, 5, 6)));
            Assert.AreEqual("[1.5]", service.GetPropertyAsString(new Bracketed(1.5)));
            Assert.AreEqual("a", service.GetPropertyAsString('a'));
            Assert.AreEqual("00000000-0000-0000-0000-000000000000", service.GetPropertyAsString(Guid.Empty));
            Assert.AreEqual("text", service.GetPropertyAsString("text"));
            Assert.AreEqual("Friday", service.GetPropertyAsString(DayOfWeek.Friday));
            Assert.AreEqual("True", service.GetPropertyAsString(true));
            Assert.AreEqual(string.Empty, service.GetPropertyAsString(null));
        }

        // A type of the caller's own that is written differently in each language
        private sealed record Bracketed(double Value) : IFormattable
        {
            public string ToString(string? format, IFormatProvider? formatProvider)
            {
                return $"[{Value.ToString(format, formatProvider)}]";
            }
        }

        // The exact text, for each layout: digits only, zeros added, a point among them or before them, and one digit before it
        [TestMethod]
        public void EveryLayoutOfANumberIsWrittenAndReadBack()
        {
            static string Negative(string text)
            {
                return string.Concat(text.Select(c => (char)('0' + '9' + 1 - c)));
            }

            foreach (var (value, exponent, digits) in new (double, int, string)[]
            {
                (7, 0, "7"), (100, 2, "100"), (12.25, 1, "12.25"), (0.5, -1, "0.5"), (0.0125, -2, "0.0125"), (0.0001, -4, "0.0001"),
                (0.00001, -5, "1"), (0.000012, -5, "1.2"), (123456789012345, 14, "123456789012345"), (1e15, 15, "1.000000000000000"), (1e16, 16, "1.0000000000000000"), (1e25, 25, "1"), (1.5e300, 300, "1.5"),
            })
            {
                Assert.AreEqual($"3{(char)(32767 + exponent)}{digits}", SortableDoubleString.ToString(value));
                Assert.AreEqual($"1{(char)(32767 - exponent)}{Negative(digits)}~", SortableDoubleString.ToString(-value));
                Assert.AreEqual((value, -value), (SortableDoubleString.ToDouble(SortableDoubleString.ToString(value)), SortableDoubleString.ToDouble(SortableDoubleString.ToString(-value))));
            }

            Assert.AreEqual($"3{(char)(32767 + 15)}2.5", SortableSingleString.ToString(2.5e15f));
            Assert.AreEqual($"1{(char)(32767 - 15)}{Negative("2.5")}~", SortableSingleString.ToString(-2.5e15f));
            Assert.AreEqual($"3{(char)(32767 + 16)}12000000000000000", SortableDecimalString.ToString(12000000000000000m));
            Assert.AreEqual($"3{(char)(32767 - 6)}0.0000012", SortableDecimalString.ToString(0.0000012m));
            Assert.AreEqual($"1{(char)(32767 - 2)}{Negative("120")}", SortableInt16String.ToString(-120));
            Assert.AreEqual($"1{(char)(32767 - 9)}{Negative("2147483648")}", SortableInt32String.ToString(int.MinValue));
            Assert.AreEqual($"3{(char)(32767 + 18)}9223372036854775807", SortableInt64String.ToString(long.MaxValue));
            Assert.AreEqual((-120, int.MinValue, long.MaxValue), (SortableInt16String.ToInt16(SortableInt16String.ToString(-120)), SortableInt32String.ToInt32(SortableInt32String.ToString(int.MinValue)), SortableInt64String.ToInt64(SortableInt64String.ToString(long.MaxValue))));
            Assert.AreEqual((-2.5e15f, 0.0000012m), (SortableSingleString.ToSingle(SortableSingleString.ToString(-2.5e15f)), SortableDecimalString.ToDecimal(SortableDecimalString.ToString(0.0000012m))));

            const string Zero = "2\u7fff0";
            Assert.AreEqual((Zero, Zero, Zero, Zero, Zero, Zero, Zero), (SortableInt16String.ToString(0), SortableInt32String.ToString(0), SortableInt64String.ToString(0), SortableSingleString.ToString(0), SortableDoubleString.ToString(-0.0), SortableDecimalString.ToString(0.00m), SortableDecimalString.ToString(-0m)));
            Assert.AreEqual((0, 0, 0L, 0f, 0.0, 0m), (SortableInt16String.ToInt16(Zero), SortableInt32String.ToInt32(Zero), SortableInt64String.ToInt64(Zero), SortableSingleString.ToSingle(Zero), SortableDoubleString.ToDouble(Zero), SortableDecimalString.ToDecimal(Zero)));
            foreach (var value in new[] { double.NaN, double.PositiveInfinity, double.NegativeInfinity })
            {
                Assert.ThrowsException<ArgumentException>(() => SortableDoubleString.ToString(value));
                Assert.ThrowsException<ArgumentException>(() => SortableSingleString.ToString((float)value));
            }

            Assert.ThrowsException<NotSupportedException>(() => SortableNumber.Encode("1", (NumberKind)9));
        }

        // --- Entities ---

        [TestMethod]
        public void EveryEntityIsWrittenAndReadBackByTheRightContext()
        {
            var options = new GraphEntitySerializationServiceOptions();
            var service = new GraphEntitySerializationService(Options.Create(options));
            var (a, b) = (NewUser("a"), NewUser("b"));
            var edge = UserLikesUserEdge.New(a, b);
            Assert.ThrowsException<GraphlessDBOperationException>(() => service.SerializeNode(a, typeof(User)));

            options.JsonContext = GraphlessDBTestContext.Default;
            var (node, link) = (service.SerializeNode(a, typeof(User)), service.SerializeEdge(edge, typeof(UserLikesUserEdge)));
            StringAssert.Contains(node, "\"username\":\"a\"", StringComparison.Ordinal);
            Assert.AreEqual(a, service.DeserializeNode(node, typeof(User)));
            Assert.AreEqual(edge, service.DeserializeEdge(link, typeof(UserLikesUserEdge)));
            Assert.ThrowsException<GraphlessDBOperationException>(() => service.DeserializeNode("null", typeof(User)));
            Assert.ThrowsException<GraphlessDBOperationException>(() => service.DeserializeEdge("null", typeof(UserLikesUserEdge)));

            // Only for the type that it is for
            options.JsonContextOverrides[typeof(User)] = new GraphlessDBTestContext(new System.Text.Json.JsonSerializerOptions());
            StringAssert.Contains(service.SerializeNode(a, typeof(User)), "\"Username\":\"a\"", StringComparison.Ordinal);
            Assert.AreEqual(link, service.SerializeEdge(edge, typeof(UserLikesUserEdge)));
        }

        [TestMethod]
        public void EveryRowOfAnEntityIsMadeAndReadBack()
        {
            var options = new GraphEntitySerializationServiceOptions { JsonContext = GraphlessDBTestContext.Default };
            var serializer = new GraphEntitySerializationService(Options.Create(options));
            var queryable = new HashSet<string>();
            var factory = new RDFTripleFactory(new Settings(1), new PartitionOfSubject(), new Types(), new Queryable(queryable), serializer, new GraphSerializationService());

            var car = new Car(GlobalId.Get<Car>("c"), VersionDetail.New, s_day1, s_day1, DateTime.MinValue, "m");
            var user = NewUser("a") with { Version = new VersionDetail(3, 5), CreatedAt = s_day1, UpdatedAt = s_day2 };
            var json = serializer.SerializeNode(user, typeof(User));
            var (u, p) = (user.Id, "p-" + user.Id);
            var typeRow = new RDFTriple(u, $"app#type#User#{u}", " ", json, p, new VersionDetail(3, 5));
            Assert.AreEqual(typeRow, factory.HasType(user));
            Assert.AreEqual(typeRow, factory.GetHasTypeRDFTriple(user));
            var blob = new RDFTriple(u, "app#blob#User#3", " ", json, p, null);
            Assert.AreEqual(blob, factory.HasBlob(user));
            Assert.AreEqual(blob, factory.GetHasBlobRDFTriple(user));
            Assert.AreEqual(user with { Version = new VersionDetail(9, 9) }, factory.GetNode(typeRow with { VersionDetail = new VersionDetail(9, 9) }));
            Assert.ThrowsException<GraphlessDBOperationException>(() => factory.GetNode(blob));

            // Only those that can be queried have rows, and some never do
            Assert.AreEqual(0, factory.GetHasPropRDFTriples(user).Count);
            queryable.UnionWith(["User.Username", "User.CreatedAt", "User.DeletedAt", "User.Version", "User.Id"]);
            Assert.AreEqual("CreatedAt,Id,Username", string.Join(",", factory.GetHasPropRDFTriples(user).Select(r => HasProp.Parse(r.Predicate).PropertyName).Order(StringComparer.Ordinal)));
            Assert.AreEqual(2, factory.GetHasPropRDFTriples(user with { Username = null! }).Count);

            var edge = new UserOwnsCarEdge(s_day1, s_day2, DateTime.MinValue, u, car.Id);
            var link = serializer.SerializeEdge(edge, typeof(UserOwnsCarEdge));
            var inRow = new RDFTriple(u, $"app#in#User#UserOwnsCarEdge#{u}#{car.Id}", " ", link, p, null);
            var outRow = new RDFTriple(car.Id, $"app#out#Car#UserOwnsCarEdge#{u}#{car.Id}", " ", link, "p-" + car.Id, null);
            Assert.AreEqual((inRow, outRow), (factory.HasInEdge(edge), factory.HasOutEdge(edge)));
            CollectionAssert.AreEqual(new[] { inRow, outRow }, factory.GetHasEdgeRDFTriples(edge));
            Assert.AreEqual((edge, edge), (factory.GetEdge(inRow), factory.GetEdge(outRow)));
            Assert.ThrowsException<GraphlessDBOperationException>(() => factory.GetEdge(typeRow));
            Assert.AreEqual(0, factory.GetHasEdgePropRDFTriples(edge).Count);
            queryable.UnionWith(["UserOwnsCarEdge.CreatedAt", "UserOwnsCarEdge.DeletedAt", "UserOwnsCarEdge.InId", "UserOwnsCarEdge.OutId"]);
            CollectionAssert.AreEqual(
                new[] { factory.HasInEdgeProp(edge, "CreatedAt", SortableInt64String.ToString(s_day1.Ticks)), factory.HasOutEdgeProp(edge, "CreatedAt", SortableInt64String.ToString(s_day1.Ticks)) },
                factory.GetHasEdgePropRDFTriples(edge));
            queryable.UnionWith(["UserLikesUserEdge.LikesUsername"]);
            Assert.AreEqual(2, factory.GetHasEdgePropRDFTriples(UserLikesUserEdge.New(user, user)).Count);
            Assert.AreEqual(0, factory.GetHasEdgePropRDFTriples(UserLikesUserEdge.New(user, user) with { LikesUsername = null! }).Count);

            var gone = edge with { DeletedAt = s_day2 };
            var goneText = serializer.SerializeEdge(gone, typeof(UserOwnsCarEdge));
            const string Times = "#2024-01-02 03:04:05.0000000Z#2024-01-02 03:04:05.0000001Z";
            CollectionAssert.AreEqual(
                new[]
                {
                    new RDFTriple(u, $"app#hadIn#User#UserOwnsCarEdge#{u}#{car.Id}{Times}", " ", goneText, p, null),
                    new RDFTriple(car.Id, $"app#hadOut#Car#UserOwnsCarEdge#{u}#{car.Id}{Times}", " ", goneText, "p-" + car.Id, null),
                },
                factory.GetHadEdgeRDFTriples(gone));

            // Empty, short, as long as fits, too long, and with a character that is cut or broken
            foreach (var (value, stored, key) in new[]
            {
                ("", "", ""), ("v#", "v#", "v#"), (new string('v', 100), new string('v', 100), new string('v', 100)), (new string('v', 101), new string('v', 101), new string('v', 100)),
                (new string('v', 99) + "\U0001F600", new string('v', 99) + "\U0001F600", new string('v', 99)), ("\ud83d", "\ufffd", "\ufffd"),
            })
            {
                var indexed = key.Length == 0 ? " " : key;
                Assert.AreEqual(key, RDFTripleFactory.GetKeyText(stored));
                Assert.AreEqual(new RDFTriple(u, $"app#prop#User#Name#{key}#{u}", indexed, stored, p, null), factory.HasProp(user, "Name", value));
                Assert.AreEqual(new RDFTriple(u, $"app#inProp#User#UserOwnsCarEdge#At#{key}#{u}#{car.Id}", indexed, stored, p, null), factory.HasInEdgeProp(edge, "At", value));
                Assert.AreEqual(new RDFTriple(car.Id, $"app#outProp#Car#UserOwnsCarEdge#At#{key}#{u}#{car.Id}", indexed, stored, "p-" + car.Id, null), factory.HasOutEdgeProp(edge, "At", value));
            }
        }

        // --- Cursors ---

        [TestMethod]
        public void EveryKindOfCursorIsWrittenAndReadBack()
        {
            var service = new GraphCursorSerializationService();
            CursorNode[] nodes =
            [
                CursorNode.Empty,
                CursorNode.EndOfDataNode,
                CursorNode.Empty with { HasType = new HasTypeCursor("s", "1", [new HasTypeCursorQueryCursor(2, PartitionPosition.Cursor, new HasTypeCursorPartitionCursor("t", "3")), new HasTypeCursorQueryCursor(0, PartitionPosition.Finish, null)]) },
                CursorNode.Empty with { HasProp = new HasPropCursor("s", "v#\u00e9\U0001F600", "1", [new HasPropCursorQueryCursor(2, PartitionPosition.Start, new HasPropCursorPartitionCursor("t", "v", "3"))]) },
                CursorNode.Empty with { HasInEdge = new HasInEdgeCursor("s", "e", "o") },
                CursorNode.Empty with { HasInEdgeProp = new HasInEdgePropCursor("s", "e", "o", "v") },
                CursorNode.Empty with { HasOutEdge = new HasOutEdgeCursor("s", "e", "i") },
                CursorNode.Empty with { HasOutEdgeProp = new HasOutEdgePropCursor("s", "e", "i", "v") },
                CursorNode.Empty with { Indexed = new IndexedCursor(4) },
            ];
            var tree = Cursor.Create(nodes[0]);
            var parent = tree.GetRootKey();
            foreach (var node in nodes)
            {
                Assert.AreEqual(Show(node), Show(service.Deserialize(service.Serialize(Cursor.Create(node))).GetRootNode()));
                tree = tree.AddChildNode(node, parent, out var child);
                parent = tree.GetNodeCount() % 2 == 0 ? child : parent;
            }

            var read = service.Deserialize(service.Serialize(tree));
            Assert.AreEqual(ShowTree(tree, tree.GetRootKey()), ShowTree(read, read.GetRootKey()));
            Assert.AreEqual(service.Serialize(tree), service.Serialize(read));
            Assert.ThrowsException<GraphlessDBOperationException>(() => service.Deserialize(Convert.ToBase64String("null"u8)));
            Assert.ThrowsException<FormatException>(() => service.Deserialize("not base 64"));
        }

        private static string Show(CursorNode node)
        {
            // The lists are equal only if they are the same list
            var lists = string.Join(";", (node.HasType?.QueryCursors.Select(c => $"{c}") ?? []).Concat(node.HasProp?.QueryCursors.Select(c => $"{c}") ?? []));
            return $"{node with { HasType = node.HasType is { } t ? t with { QueryCursors = [] } : null, HasProp = node.HasProp is { } p ? p with { QueryCursors = [] } : null }} {lists}";
        }

        private static string ShowTree(Cursor cursor, string key)
        {
            return $"{key}{Show(cursor.GetSubTree(key).GetRootNode())}({string.Join(",", cursor.GetChildNodeKeys(key).Select(k => ShowTree(cursor, k)))})";
        }

        [TestMethod]
        public void EveryPartOfACursorIsKeptAsItGrows()
        {
            static CursorNode Node(string id)
            {
                return CursorNode.Empty with { EndOfData = id };
            }

            static string Names(Cursor cursor, string key)
            {
                return $"{cursor.GetSubTree(key).GetRootNode().EndOfData}({string.Join(",", cursor.GetChildNodeKeys(key).Select(k => Names(cursor, k)))})";
            }

            var cursor = Cursor.Create(Node("r"));
            Assert.AreEqual((1, "[0]", "r", "r"), (cursor.GetNodeCount(), cursor.GetRootKey(), cursor.GetRootNode().EndOfData, cursor.GetRootNodeOrDefault()?.EndOfData));
            Assert.IsNull(new Cursor(Collections.ImmutableTree<string, CursorNode>.Empty).GetRootNodeOrDefault());
            cursor = cursor.AddChildNode(Node("a"), "[0]", out var a).AddChildNode(Node("b"), "[0]", out var b).AddChildNode(Node("c"), a, out var c);
            Assert.AreEqual(("[0,0]", "[0,1]", "[0,0,0]"), (a, b, c));
            for (var i = 2; i < 12; i++)
            {
                cursor = cursor.AddChildNode(Node($"{i}"), "[0]", out var next);
                Assert.AreEqual($"[0,{i}]", next);
            }

            Assert.AreEqual("r(a(c()),b(),2(),3(),4(),5(),6(),7(),8(),9(),10(),11())", Names(cursor, "[0]"));
            Assert.AreEqual("a,b,2,3,4,5,6,7,8,9,10,11", string.Join(",", cursor.GetChildNodes("[0]").Select(n => n.EndOfData)));
            Assert.AreEqual("a(c())|b()", string.Join("|", cursor.GetSubTrees("[0]").Take(2).Select(t => Names(t, t.GetRootKey()))));
            var small = cursor.GetSubTree(a);
            var joined = small.AddSubTree(small, "[0,0]");
            Assert.AreEqual("a(c(a(c())))", Names(joined, "[0]"));
            Assert.AreEqual("n(a(c(a(c()))))", Names(joined.AddAsParentToRoot(Node("n")), "[0]"));
        }

        // --- Pages ---

        [TestMethod]
        public void EveryCombinationOfPageArgumentsIsKeptOrRefused()
        {
            foreach (var first in new int?[] { null, 0, 2, -1 })
            {
                foreach (var last in new int?[] { null, 0, 3, -1 })
                {
                    foreach (var after in new[] { null, "a" })
                    {
                        foreach (var before in new[] { null, "b" })
                        {
                            var isRight = (first, last, after, before) is ( >= 0, null, _, null) or (null, >= 0, null, _);
                            if (!isRight)
                            {
                                Assert.ThrowsException<ArgumentException>(() => new ConnectionArguments(first, after, last, before));
                                continue;
                            }

                            var page = new ConnectionArguments(first, after, last, before);
                            Assert.AreEqual((first, after, last, before), (page.First, page.After, page.Last, page.Before));
                            Assert.AreEqual((first ?? last, first ?? last), (page.Count(), ConnectionArgumentsExtensions.Count(page)));
                            var cursor = after ?? before;
                            Assert.AreEqual((cursor, cursor != null), (page.CursorOrDefault(), page.HasCursor()));
                            if (cursor == null)
                            {
                                Assert.ThrowsException<GraphlessDBOperationException>(page.Cursor);
                            }
                            else
                            {
                                Assert.AreEqual(cursor, page.Cursor());
                            }

                            var moved = page.WithCursor("c");
                            Assert.AreEqual((first, first != null ? "c" : null, last, last != null ? "c" : null), (moved.First, moved.After, moved.Last, moved.Before));
                            Assert.IsNull(page.WithCursor(null).CursorOrDefault());
                            var resized = page.WithCount(9);
                            Assert.AreEqual((first != null ? 9 : null, after, last != null ? 9 : null, before), (resized.First, resized.After, resized.Last, resized.Before));
                        }
                    }
                }
            }

            foreach (var page in new[] { ConnectionArguments.GetFirst(1, ""), ConnectionArguments.GetLast(1, "") })
            {
                Assert.ThrowsException<GraphlessDBOperationException>(page.CursorOrDefault);
            }

            Assert.AreEqual((25, 1, int.MaxValue), (ConnectionArguments.Default.First, ConnectionArguments.FirstOne.First, ConnectionArguments.FirstMax.First));
            Assert.AreEqual((4, "a"), (ConnectionArguments.GetFirst(4, "a").First, ConnectionArguments.GetFirst(4, "a").After));
            Assert.AreEqual((4, "b"), (ConnectionArguments.GetLast(4, "b").Last, ConnectionArguments.GetLast(4, "b").Before));
        }

        private static Connection<RelayEdge<string>, string> Letters(string letters, bool next = false, bool previous = false)
        {
            return new Connection<RelayEdge<string>, string>(
                [.. letters.Select(l => new RelayEdge<string>($"{l}", $"{l}!"))],
                new PageInfo(next, previous, letters.Length == 0 ? "" : letters[..1], letters.Length == 0 ? "" : letters[^1..]));
        }

        private static string Show(Connection<RelayEdge<string>, string> page)
        {
            Assert.IsTrue(page.Edges.All(e => e.Node == e.Cursor + "!"));
            return $"{string.Concat(page.Edges.Select(e => e.Cursor))} {page.PageInfo.StartCursor}-{page.PageInfo.EndCursor}{(page.PageInfo.HasPreviousPage ? " previous" : "")}{(page.PageInfo.HasNextPage ? " next" : "")}";
        }

        [TestMethod]
        public void EveryPartOfAConnectionIsTaken()
        {
            var all = Letters("abcd");
            Assert.AreEqual(("abcd a-d", "cd c-d previous", "d d-d previous"), (Show(all.FromCursorInclusive("a")), Show(all.FromCursorInclusive("c")), Show(all.FromCursorInclusive("d"))));
            Assert.AreEqual(("bcd b-d previous", "d d-d previous", " - previous"), (Show(all.FromCursorExclusive("a")), Show(all.FromCursorExclusive("c")), Show(all.FromCursorExclusive("d"))));
            Assert.AreEqual(("a a-a next", "abc a-c next", "abcd a-d"), (Show(all.ToCursorInclusive("a")), Show(all.ToCursorInclusive("c")), Show(all.ToCursorInclusive("d"))));
            Assert.AreEqual((" - next", "ab a-b next", "abc a-c next"), (Show(all.ToCursorExclusive("a")), Show(all.ToCursorExclusive("c")), Show(all.ToCursorExclusive("d"))));
            foreach (var (page, cursor) in new[] { (all, "x"), (Letters("aba"), "a") })
            {
                Assert.ThrowsException<GraphlessDBOperationException>(() => page.FromCursorInclusive(cursor));
                Assert.ThrowsException<GraphlessDBOperationException>(() => page.FromCursorExclusive(cursor));
                Assert.ThrowsException<GraphlessDBOperationException>(() => page.ToCursorInclusive(cursor));
                Assert.ThrowsException<GraphlessDBOperationException>(() => page.ToCursorExclusive(cursor));
                Assert.ThrowsException<GraphlessDBOperationException>(() => page.GetPagedConnection(ConnectionArguments.GetFirst(1, cursor)));
            }

            // Its cursors can be those of rows whose nodes have been deleted, so they are kept if nothing is left out
            var wider = Letters("ab") with { PageInfo = new PageInfo(true, false, "0", "z") };
            Assert.AreSame(wider, wider.Truncate(ConnectionArguments.GetFirst(2)));
            Assert.AreSame(wider, wider.Truncate(ConnectionArguments.GetFirst(3)));

            // Cursors are not in order, as they are encoded
            Assert.AreEqual("ac a-c previous", Show(Letters("dbac").GetPagedConnection(ConnectionArguments.GetFirst(1, "b"))));

            foreach (var (next, previous) in new[] { (false, false), (false, true), (true, false), (true, true) })
            {
                var flags = (previous ? " previous" : "") + (next ? " next" : "");
                var (one, two, none) = (Letters("a", next, previous), Letters("ab", next, previous), Letters("", next, previous));
                Assert.AreEqual("a a-a" + flags, Show(one.Single()));
                Assert.ThrowsException<InvalidOperationException>(() => two.Single());
                Assert.ThrowsException<InvalidOperationException>(() => none.Single());
                Assert.AreEqual(("a a-a" + flags, " -" + flags), (Show(one.SingleOrDefault()), Show(none.SingleOrDefault())));
                Assert.ThrowsException<InvalidOperationException>(() => two.SingleOrDefault());
                Assert.AreEqual(("a a-b" + flags, "a a-b" + flags, " -" + flags), (Show(two.First()), Show(two.FirstOrDefault()), Show(none.FirstOrDefault())));
                Assert.ThrowsException<InvalidOperationException>(() => none.First());
                Assert.AreEqual("AB a-b" + flags, Show(two.Select<string, string>(e => new RelayEdge<string>(e.Cursor.ToUpperInvariant(), e.Cursor.ToUpperInvariant() + "!"))));
                Assert.AreEqual("01 a-b" + flags, Show(two.Select<string, string>((e, i) => new RelayEdge<string>($"{i}", $"{i}!"))));

                // Whether there was more already is kept, and what is left out is more
                foreach (var count in new[] { 2, 3 })
                {
                    Assert.AreEqual("ab a-b" + flags, Show(two.Truncate(ConnectionArguments.GetFirst(count))));
                    Assert.AreEqual("ab a-b" + flags, Show(two.Truncate(ConnectionArguments.GetLast(count))));
                }

                Assert.AreEqual("a a-a" + (previous ? " previous" : "") + " next", Show(two.Truncate(ConnectionArguments.GetFirst(1))));
                Assert.AreEqual("a a-a" + " previous" + (next ? " next" : ""), Show(two.Truncate(ConnectionArguments.GetLast(1))));
                Assert.AreEqual(" - previous" + (next ? " next" : ""), Show(two.Truncate(ConnectionArguments.GetLast(0))));

                Assert.AreEqual("ab a-b" + flags, Show(two.GetPagedConnection(null)));
                Assert.AreEqual("ab a-b" + flags, Show(two.GetPagedConnection(ConnectionArguments.GetFirst(1))));
                Assert.AreEqual("ab a-b" + flags, Show(two.GetPagedConnection(ConnectionArguments.GetFirst(1, " "))));
                Assert.AreEqual("ab a-b" + flags, Show(two.GetPagedConnection(ConnectionArguments.GetLast(1, " "))));
                Assert.AreEqual("b b-b previous" + (next ? " next" : ""), Show(two.GetPagedConnection(ConnectionArguments.GetFirst(1, "a"))));
                Assert.AreEqual(" - previous" + (next ? " next" : ""), Show(two.GetPagedConnection(ConnectionArguments.GetFirst(1, "b"))));

                // What there was already is kept
                Assert.AreEqual(("ab a-b" + flags, "ab a-b" + flags), (Show(two.FromCursorInclusive("a")), Show(two.ToCursorInclusive("b"))));
                Assert.AreEqual("b b-b previous" + (next ? " next" : ""), Show(two.FromCursorExclusive("a")));
                Assert.AreEqual("a a-a" + (previous ? " previous" : "") + " next", Show(two.ToCursorExclusive("b")));
                Assert.ThrowsException<NotSupportedException>(() => two.GetPagedConnection(ConnectionArguments.GetLast(1, "b")));
            }

            var three = Letters("abc");
            Assert.AreEqual(("ab a-b next", "c c-c previous"), (Show(three.Truncate(ConnectionArguments.GetFirst(2))), Show(three.GetPagedConnection(ConnectionArguments.GetFirst(1, "b")))));
            foreach (var page in new[] { ConnectionArguments.GetFirst(1), ConnectionArguments.GetFirst(1, " "), ConnectionArguments.GetLast(1), ConnectionArguments.GetLast(1, " ") })
            {
                Assert.AreSame(three, three.GetPagedConnection(page));
            }

            Assert.AreEqual(("ab a-b", " -"), (Show(Letters("ab", true, true).Edges.ToConnection()), Show(Letters("").Edges.ToConnection())));
            Assert.AreEqual("a!b!", string.Concat(Letters("ab").ToImmutableNodeList()));
        }

        [TestMethod]
        public void EveryEdgeIsConvertedWithItsCursor()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            var link = UserLikesUserEdge.New(a, b);
            var (node, edge) = (new RelayEdge<INode>("c", a), new RelayEdge<IEdge>("d", link));
            Assert.AreEqual(("c", a), (node.AsType<User>().Cursor, node.AsType<User>().Node));
            Assert.AreEqual(("d", link), (edge.AsType<UserLikesUserEdge>().Cursor, edge.AsType<UserLikesUserEdge>().Node));
            Assert.ThrowsException<InvalidCastException>(node.AsType<Car>);
            Assert.ThrowsException<InvalidCastException>(edge.AsType<UserOwnsCarEdge>);

            var info = new PageInfo(true, false, "x", "y");
            var nodes = new Connection<RelayEdge<INode>, INode>([node], info).AsType<User>();
            var edges = new Connection<RelayEdge<IEdge>, IEdge>([edge], info).AsType<UserLikesUserEdge>();
            Assert.AreEqual((info, "c", a), (nodes.PageInfo, nodes.Edges.Single().Cursor, nodes.Edges.Single().Node));
            Assert.AreEqual((info, "d", link), (edges.PageInfo, edges.Edges.Single().Cursor, edges.Edges.Single().Node));

            var letters = Letters("ab").Edges;
            Assert.AreEqual("a a-a", Show(letters[0].AsConnection()));
            Assert.AreEqual(("a", null, null), (letters[0].GetNullableCursor(), new RelayEdge<string>("", "").GetNullableCursor(), new RelayEdge<string>(null!, "").GetNullableCursor()));
            Assert.AreEqual(("a", "b"), (letters.TryGetStartCursor(), letters.TryGetEndCursor()));
            Assert.AreEqual((null, null), (letters.Clear().TryGetStartCursor(), letters.Clear().TryGetEndCursor()));
        }

        private static User NewUser(string name)
        {
            return User.New(name) with { Id = GlobalId.Get<User>(name) };
        }

        private sealed class Settings(int partitionCount) : IGraphSettingsService
        {
            public GraphSettings GetGraphSettings()
            {
                return new("Table", "app", partitionCount, "byPred", "byObj");
            }
        }

        private sealed class PartitionOfSubject : IGraphPartitionService
        {
            public string GetPartition(string id)
            {
                return "p-" + id;
            }
        }

        private sealed class Types : IGraphEntityTypeService
        {
            public Type GetEntityType(string typeName)
            {
                return new[] { typeof(User), typeof(Car), typeof(UserOwnsCarEdge), typeof(UserLikesUserEdge) }.Single(t => t.Name == typeName);
            }
        }

        private sealed class Queryable(HashSet<string> names) : IGraphQueryablePropertyService
        {
            public bool IsQueryableProperty(string typeName, string propertyName)
            {
                return names.Contains($"{typeName}.{propertyName}");
            }
        }
    }
}
