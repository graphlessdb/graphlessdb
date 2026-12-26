/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */


extern alias Analyzers;

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using System.Reflection;
using Analyzers::GraphlessDB.Collections.Immutable;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Analyzers.Tests
{
    /// <summary>
    /// Covers every case of the files that LEDGER.csv has as Tested, except for the code that is generated. See GeneratedCodeTests.
    /// </summary>
    [TestClass]
    public sealed class EveryCaseTests
    {
        [TestMethod]
        public void EveryListAndDictionaryIsEqualOnlyToTheSame()
        {
            string?[] items = [null, "a", "b"];
            var lists = new List<ImmutableList<string?>> { ImmutableList<string?>.Empty };
            for (var i = 0; lists[i].Count < 3; i++)
            {
                lists.AddRange(items.Select(lists[i].Add));
            }

            foreach (var a in lists)
            {
                var first = a.ToImmutableListSequence();
                var firstByKey = new ImmutableDictionarySequence<int, string?>(ByPosition(a));
                Assert.AreSame(a, first.Items);
                Assert.IsFalse(first.Equals(null) || first.Equals(a) || firstByKey.Equals(null) || firstByKey.Equals(firstByKey.Items));
                foreach (var b in lists)
                {
                    var second = new ImmutableListSequence<string?>([.. b]);
                    var secondByKey = new ImmutableDictionarySequence<int, string?>(ByPosition(b));
                    Assert.AreEqual(ReferenceEquals(a, b), first.Equals(second));
                    Assert.AreEqual(ReferenceEquals(a, b), firstByKey.Equals(secondByKey));
                    Assert.IsTrue(!ReferenceEquals(a, b) || (first.GetHashCode(), firstByKey.GetHashCode()) == (second.GetHashCode(), secondByKey.GetHashCode()));
                }
            }

            Assert.AreNotEqual(new ImmutableDictionarySequence<int, string?>(ByPosition([null])), new ImmutableDictionarySequence<int, string?>(ImmutableDictionary<int, string?>.Empty.Add(2, null)));

            // Others mostly have other hash codes. A null at the start is not counted
            Assert.IsTrue(lists.Select(l => l.ToImmutableListSequence().GetHashCode()).Distinct().Count() > 25);
            Assert.IsTrue(lists.Select(l => new ImmutableDictionarySequence<int, string?>(ByPosition(l)).GetHashCode()).Distinct().Count() > 35);

            static ImmutableDictionary<int, string?> ByPosition(ImmutableList<string?> list)
            {
                return list.Select((item, i) => (item, i)).ToImmutableDictionary(e => e.i + 1, e => e.item);
            }
        }

        [TestMethod]
        public void EveryChangeToAListGivesANewOne()
        {
            var source = ImmutableList.Create("a", "b", "c").ToImmutableListSequence();
            Expect(ImmutableListSequenceExtensions.Add(source, "d"), "abcd");
            Expect(ImmutableListSequenceExtensions.Add(source, ["d", "e"]), "abcde");
            Expect(ImmutableListSequenceExtensions.SetItem(source, 1, "x"), "axc");
            Expect(ImmutableListSequenceExtensions.ReplaceSingle(source, i => i == "b", i => i + "x"), "abxc");
            Expect(source.Items.AddIf(true, "d").ToImmutableListSequence(), "abcd");
            Expect(source.Items.AddIf(false, "d").ToImmutableListSequence(), "abc");
            Assert.ThrowsException<InvalidOperationException>(() => ImmutableListSequenceExtensions.ReplaceSingle(source, i => i != "b", i => i));
            Assert.ThrowsException<InvalidOperationException>(() => ImmutableListSequenceExtensions.ReplaceSingle(source, i => i == "x", i => i));
            Assert.AreEqual((1, -1), (ImmutableListSequenceExtensions.IndexOf(source, "b"), ImmutableListSequenceExtensions.IndexOf(source, "x")));

            void Expect(ImmutableListSequence<string> actual, string expected)
            {
                Assert.AreEqual(expected, string.Concat(actual.Items));
                Assert.AreEqual("abc", string.Concat(source.Items));
            }
        }

        [TestMethod]
        public void EveryMessageIsLoggedOnceIfItsLevelIs()
        {
            var level = GeneratorLogging.CurrentLevel;
            var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N"));
            var pathField = typeof(GeneratorLogging).GetField("s_logFilePath", BindingFlags.NonPublic | BindingFlags.Static)!;
            try
            {
                // Nothing is logged unless there is a path
                GeneratorLogging.SetLoggingLevel(LoggingLevel.Info);
                Assert.AreEqual(LoggingLevel.Info, GeneratorLogging.CurrentLevel);
                GeneratorLogging.LogMessage(path, LoggingLevel.Error);
                GeneratorLogging.EndLogging();

                GeneratorLogging.SetLogFilePath(path);
                GeneratorLogging.EndLogging();
                Assert.IsFalse(File.Exists(path));
                GeneratorLogging.LogMessage(path + "1", LoggingLevel.Debug);
                Assert.AreEqual(string.Empty, File.ReadAllText(path));
                GeneratorLogging.LogMessage(path + "2");
                GeneratorLogging.LogMessage(path + "3", LoggingLevel.Error);
                GeneratorLogging.LogMessage(path + "2");
                var expected = $"{path}2\n[Error start]\n{path}3\n[Error end]\n\n";
                Assert.AreEqual(expected, File.ReadAllText(path));

                GeneratorLogging.EndLogging();
                var end = File.ReadAllText(path)[expected.Length..];
                StringAssert.Matches(end, new System.Text.RegularExpressions.Regex(@"^\[\+\] Logging ended at \d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d{3}\n$"));
            }
            finally
            {
                pathField.SetValue(null, null);
                GeneratorLogging.SetLoggingLevel(level);
                File.Delete(path);
            }
        }

        private const string At = "CreatedAt: DateTime";

        private static string Error(Action action)
        {
            return Assert.ThrowsException<InvalidOperationException>(action).Message;
        }

        [TestMethod]
        public void EveryKindOfInvalidSchemaIsReported()
        {
            foreach (var (space, name, expected) in new[] { (" ", "Graph", "Graph Namespace was null or whitespace"), ("App", " ", "Graph Name was null or whitespace") })
            {
                Assert.AreEqual(expected, Error(() => GraphSchemaParser.Default.Parse(space, name, "")));
            }

            foreach (var (schema, expected) in new[]
            {
                ($"node A {{\n{At}\n}}\nnode A {{\n{At}\n}}", "Graph had more than one 'A'"),
                ("node A {\nCreatedAt: String\n}", "Graph node 'A' must have 'CreatedAt: DateTime'"),
                ("node A {\nCreated: DateTime\n}", "Graph node 'A' must have 'CreatedAt: DateTime'"),
                ("edge E {\nin X: A\nout Y: A\n}\nedge F {\nin Q: A\nout X: B\n}", "Graph node had duplicate edge name 'A.X on 'E,F''"),
                ("edge E {\nin X: A\nout Y: A\n}\nedge F {\nin Z: B\nout X: C\n}\nedge G {\nin Q: A\nout Y: B\n}", "Graph node had duplicate edge name 'A.Y on 'E,G''"),
                // The first, if there are several
                ("edge E {\nin X: A\nout Y: B\n}\nedge F {\nin X: A\nout Y: B\n}", "Graph node had duplicate edge name 'A.Y on 'E,F''"),
                ($"node A {{\n{At}\n}}\nnode B {{\n{At}\n}}\nnode B {{\n{At}\n}}\nnode A {{\n{At}\n}}", "Graph had more than one 'A'"),
                ("node A {\n}\nnode B {\n}", "Graph node 'A' must have 'CreatedAt: DateTime'"),
                ("edge E {\nin X: A\n}", "Edge 'E' must have 'in' and 'out'"), ("edge E {\nout X: A\n}", "Edge 'E' must have 'in' and 'out'"),
                ("enum C {\nRed", "Invalid schema format, 'C' has no '}'"), ($"node A {{\n{At}", "Invalid schema format, 'A' has no '}'"),
                ("node A{", "Invalid schema format 'node A{'"), ("node A", "Invalid schema format 'node A'"), ("nodes A {", "Invalid schema format 'nodes A {'"),
                ("node {", "Invalid schema format 'node {'"), ("node A B {", "Invalid schema format 'node A B {'"), ("node A-B {", "Invalid schema format 'node A-B {'"),
                ("enum C {\nRed Green\n}", "Invalid schema format 'Red Green'"), ("node A {\nin X: B\n}", "Invalid schema format 'in X: B'"), ("}", "Invalid schema format '}'"),
                ("node A {\nX\n}", "Invalid schema format 'X'"), ("node A {\nX: Y: Z\n}", "Invalid schema format 'X: Y: Z'"),
                ("node A {\n: Y\n}", "Invalid schema format ': Y'"), ("node A {\nX:\n}", "Invalid schema format 'X:'"),
                ("edge E {\nin X\n}", "Invalid schema format 'in X'"), ("edge E {\nout X\n}", "Invalid schema format 'out X'"),
            })
            {
                Assert.AreEqual(expected, Error(() => GraphSchemaParser.Default.Parse("App", "Graph", schema)));
            }
        }

        [TestMethod]
        public void EveryPartOfASchemaIsRead()
        {
            var text = $"enum C_1 {{\n Red\n\nGreen\n}}\r\nenum D {{\n}}\nnode A {{\n{At}\nin_: Id\n }}\nedge E {{\nin X : A\n out Y:B\nPaint: C_1\n}}\n edge F {{\nin V: A\nout W: A\n}}";
            var schema = GraphSchemaParser.Default.Parse("App", "Graph", text);
            Assert.AreEqual("App Graph C_1(Red,Green) D() A(CreatedAt:DateTime,in_:Id) EEdge[X:A Y:B](Paint:C_1) FEdge[V:A W:A]()", Show(schema));

            var other = GraphSchemaParser.Default.Parse("Other", "Name", $"enum G {{\n}}\nnode H {{\n{At}\n}}");
            Assert.AreEqual("Other Name C_1(Red,Green) D() G() A(CreatedAt:DateTime,in_:Id) EEdge[X:A Y:B](Paint:C_1) FEdge[V:A W:A]() H(CreatedAt:DateTime)", Show(schema.Add(other)));
            Assert.AreSame(schema, schema.ThrowIfInvalid());
            Assert.ThrowsException<NotSupportedException>(() => new OtherEntity().GetClassName());

            static string Show(GraphSchema schema)
            {
                return string.Join(" ", new[] { schema.Namespace, schema.Name }
                    .Concat(schema.Enums.Items.Select(e => $"{e.Name}({string.Join(",", e.Values.Items)})"))
                    .Concat(schema.Entities.Items.Select(e => e.GetClassName()
                        + (e is Edge edge ? $"[{edge.In.FriendlyName}:{edge.In.NodeName} {edge.Out.FriendlyName}:{edge.Out.NodeName}]" : string.Empty)
                        + $"({string.Join(",", e.Properties.Items.Select(p => $"{p.Name}:{p.Type}"))})")));
            }
        }

        private sealed record OtherEntity() : Entity("Other", ImmutableListSequence<EntityProperty>.Empty);
    }
}
