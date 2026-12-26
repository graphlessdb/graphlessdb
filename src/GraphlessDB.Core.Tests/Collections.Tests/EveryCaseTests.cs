/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using GraphlessDB.Collections.Immutable;
using GraphlessDB.Linq;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Collections.Tests
{
    /// <summary>
    /// Covers every case of the files that LEDGER.csv has as Tested, which make no requests.
    /// </summary>
    [TestClass]
    public sealed class EveryCaseTests
    {
        // Every list of up to three of these, so that every way to differ is there
        private static ImmutableList<ImmutableList<string?>> Lists()
        {
            string?[] items = [null, "a", "b"];
            var lists = new List<ImmutableList<string?>> { ImmutableList<string?>.Empty };
            for (var i = 0; lists[i].Count < 3; i++)
            {
                lists.AddRange(items.Select(lists[i].Add));
            }

            return [.. lists];
        }

        [TestMethod]
        public void EveryListIsEqualOnlyToTheSameList()
        {
            var lists = Lists();
            Assert.AreEqual(40, lists.Count);
            foreach (var a in lists)
            {
                var first = a.ToImmutableListSequence();
                Assert.AreSame(a, first.Items);
                Assert.IsFalse(first.Equals(null) || first.Equals(a));
                foreach (var b in lists)
                {
                    var second = new ImmutableListSequence<string?>([.. b]);
                    Assert.AreEqual(ReferenceEquals(a, b), first.Equals(second));
                    Assert.IsTrue(!first.Equals(second) || first.GetHashCode() == second.GetHashCode());
                }
            }

            // Other lists mostly have other hash codes, or finding them would be slow. A null at the start is not counted
            Assert.IsTrue(lists.Select(l => l.ToImmutableListSequence().GetHashCode()).Distinct().Count() > 25);
            Assert.AreEqual(0, ImmutableListSequence<string>.Empty.Items.Count);
            Assert.AreEqual(1, ImmutableList.Create("a").AddIf(false, "b").Count);
            Assert.AreEqual("ab", string.Concat(ImmutableList.Create("a").AddIf(true, "b")));
        }

        [TestMethod]
        public void EveryChangeToAListGivesANewOne()
        {
            var source = ImmutableList.Create("a", "b", "c").ToImmutableListSequence();
            Expect(ImmutableListSequenceExtensions.Add(source, "d"), "abcd");
            Expect(ImmutableListSequenceExtensions.Add(source, ["d", "e"]), "abcde");
            Expect(ImmutableListSequenceExtensions.SetItem(source, 1, "x"), "axc");
            Expect(ImmutableListSequenceExtensions.ReplaceSingle(source, i => i == "b", i => i + "x"), "abxc");
            Assert.ThrowsException<InvalidOperationException>(() => ImmutableListSequenceExtensions.ReplaceSingle(source, i => i != "b", i => i));
            Assert.ThrowsException<InvalidOperationException>(() => ImmutableListSequenceExtensions.ReplaceSingle(source, i => i == "x", i => i));
            Assert.AreEqual((1, -1), (ImmutableListSequenceExtensions.IndexOf(source, "b"), ImmutableListSequenceExtensions.IndexOf(source, "x")));

            void Expect(ImmutableListSequence<string> actual, string expected)
            {
                Assert.AreEqual(expected, string.Concat(actual.Items));
                Assert.AreEqual("abc", string.Concat(source.Items));
            }
        }

        // Every dictionary of up to two of these
        private static ImmutableList<ImmutableDictionary<string, string?>> Dictionaries()
        {
            string?[] values = ["none", null, "x", "y"];
            return
            [
                .. from a in values
                   from b in values
                   select new[] { ("a", a), ("b", b) }.Where(kv => kv.Item2 != "none").ToImmutableDictionary(kv => kv.Item1, kv => kv.Item2),
            ];
        }

        // The keys have the same hash code, so that the order they are added in is the order they are read in
        private sealed class SameHash : IEqualityComparer<string>
        {
            public bool Equals(string? x, string? y)
            {
                return x == y;
            }

            public int GetHashCode(string obj)
            {
                return 1;
            }
        }

        private static ImmutableDictionary<string, string?> Reverse(ImmutableDictionary<string, string?> source)
        {
            return ImmutableDictionary.Create<string, string?>(new SameHash()).AddRange(source.OrderByDescending(kv => kv.Key));
        }

        [TestMethod]
        public void EveryDictionaryIsEqualOnlyToTheSameDictionary()
        {
            var dictionaries = Dictionaries();
            Assert.AreEqual(16, dictionaries.Count);
            foreach (var a in dictionaries)
            {
                var first = new ImmutableDictionarySequence<string, string?>(a);
                Assert.AreSame(a, first.Items);
                Assert.IsFalse(first.Equals(null) || first.Equals(a));
                foreach (var b in dictionaries)
                {
                    var second = new ImmutableDictionarySequence<string, string?>(Reverse(b));
                    Assert.AreEqual(ReferenceEquals(a, b), first.Equals(second));
                    Assert.IsTrue(!first.Equals(second) || first.GetHashCode() == second.GetHashCode());
                }
            }

            Assert.IsTrue(dictionaries.Select(d => new ImmutableDictionarySequence<string, string?>(d).GetHashCode()).Distinct().Count() > 13);
        }

        private sealed record Structure(int Value) : IStructuralEquatable
        {
            public bool Equals(object? other, IEqualityComparer comparer)
            {
                return other is Structure s && s.Value % 10 == Value % 10;
            }

            public int GetHashCode(IEqualityComparer comparer)
            {
                return Value % 10;
            }
        }

        [TestMethod]
        public void EveryKindOfStructureIsComparedByItsContents()
        {
            var comparer = ImmutableStructuralEqualityComparer.Default;
            object?[] values =
            [
                null, 1, 2, "a", new Structure(3), (1, "a"), (1, "b"), (1, (object)ImmutableList.Create("a")),
                .. Lists(),
                .. Dictionaries(),
                ImmutableList.Create<object?>(ImmutableList.Create(1), ImmutableList.Create(2)),
                ImmutableList.Create<object?>(ImmutableList.Create(1, 2), ImmutableList<int>.Empty),
                Dictionaries()[5].ToImmutableDictionary(kv => kv.Key, kv => ImmutableList.Create(kv.Value)),
            ];
            object?[] copies =
            [
                null, 1, 2, "a", new Structure(13), (1, "a"), (1, "b"), (1, (object)new[] { "a" }),
                .. Lists().Select(l => l.ToArray()),
                .. Dictionaries().Select(Reverse),
                new object[] { new[] { 1 }, new[] { 2 } },
                new object[] { new[] { 1, 2 }, Array.Empty<int>() },
                Dictionaries()[5].ToDictionary(kv => kv.Key, kv => new[] { kv.Value }),
            ];
            Assert.AreEqual(values.Length, copies.Length);
            for (var i = 0; i < values.Length; i++)
            {
                for (var j = 0; j < copies.Length; j++)
                {
                    Assert.AreEqual(i == j, comparer.Equals(values[i], copies[j]), $"{i} {j}");
                }

                Assert.IsTrue(values[i] == null || comparer.GetHashCode(values[i]!) == comparer.GetHashCode(copies[i]!), $"{i}");
            }

            // Lists that differ only in order, or that have an item twice, can have the same hash code
            Assert.IsTrue(values.OfType<object>().Select(comparer.GetHashCode).Distinct().Count() > 20);
        }

        private static string Show(ImmutableGraph<string, string, char> graph)
        {
            return string.Join(" ", graph.Nodes.ByKey.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key}:{kv.Value}")
                .Concat(graph.Edges.ByInKey.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key}>{string.Join(",", kv.Value)}"))
                .Concat(graph.Edges.ByOutKey.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key}<{string.Join(",", kv.Value)}")));
        }

        [TestMethod]
        public void EveryPartOfAGraphIsKept()
        {
            var none = ImmutableGraph<string, string, char>.Empty;
            var nodes = none.AddNode('a', "A").AddNode('b', "B").AddNode('c', "C");
            var graph = nodes.AddEdge('a', 'b', "ab").AddEdge('a', 'c', "ac").AddEdge('b', 'c', "bc");
            Assert.AreEqual("a:A b:B c:C a>ab,ac b>bc b<ab c<ac,bc", Show(graph));
            Assert.AreEqual("a:A b:B c:C", Show(nodes));
            Assert.AreEqual(string.Empty, Show(none));
            Assert.ThrowsException<ArgumentException>(() => nodes.AddNode('a', "x"));
            Assert.ThrowsException<ArgumentException>(() => nodes.AddEdge('a', 'x', "ax"));
            Assert.ThrowsException<ArgumentException>(() => nodes.AddEdge('x', 'a', "xa"));

            // Those that are not the start of any edge
            Assert.AreEqual("c", string.Concat(graph.GetRootKeys()));
            Assert.AreEqual("C", string.Concat(graph.GetRootNodes()));

            var same = ImmutableGraph.Create(["C", "B", "A"], n => char.ToLowerInvariant(n[0]), ["ab", "ac", "bc"], e => e[0], e => e[1]);
            Assert.AreEqual(Show(graph), Show(same));
            Assert.AreEqual(graph, same);
            Assert.AreEqual(graph.GetHashCode(), same.GetHashCode());
            var others = new[] { none, nodes, nodes.AddEdge('a', 'b', "ab"), nodes.AddEdge('a', 'c', "ab"), nodes.AddEdge('c', 'b', "ab") };
            foreach (var other in others)
            {
                Assert.AreNotEqual(graph, other);
                Assert.AreEqual(1, others.Count(o => o.Equals(other)));
            }

            Assert.IsTrue(others.Append(graph).Select(o => o.Edges.GetHashCode()).Distinct().Count() > 2);
            Assert.AreNotEqual(none.Nodes.GetHashCode(), nodes.Nodes.GetHashCode());
            Assert.AreNotEqual(nodes.AddEdge('a', 'b', "ab").Edges.GetHashCode(), nodes.AddEdge('a', 'c', "ab").Edges.GetHashCode());
            Assert.IsFalse(graph.Nodes.Equals(null) || graph.Edges.Equals(null));
            Assert.IsFalse(graph.Nodes.Equals("x", ImmutableStructuralEqualityComparer.Default));
            Assert.IsFalse(graph.Edges.Equals("x", ImmutableStructuralEqualityComparer.Default));
        }

        // Each node and its children in order, from the root. Fails if an edge is not known from both of its ends
        private static string Show(ImmutableTree<string, string> tree)
        {
            if (tree.Nodes.ByKey.IsEmpty)
            {
                return string.Empty;
            }

            Assert.AreEqual(tree.Edges.ByInKey.Values.Sum(e => e.Count), tree.Edges.ByOutKey.Count);
            foreach (var (key, edges) in tree.Edges.ByOutKey)
            {
                Assert.AreEqual(key, edges.Single().OutKey);
                CollectionAssert.Contains(tree.Edges.ByInKey[edges[0].InKey], edges[0]);
            }

            return ShowNode(tree.Edges.ByOutKey.Keys.Aggregate(tree.Nodes.ByKey.Keys, (keys, key) => keys.Where(k => k != key)).Single());

            string ShowNode(string key)
            {
                var children = tree.Edges.ByInKey.GetValueOrDefault(key, []).Select(e => ShowNode(e.OutKey));
                return $"{key}{tree.Nodes.ByKey[key]}({string.Concat(children)})";
            }
        }

        [TestMethod]
        public void EveryPartOfATreeIsKept()
        {
            var none = ImmutableTree<string, string>.Empty;
            var root = none.AddNode("a", "1");
            var tree = root.AddChildNode("a", "b", "2").AddChildNode("a", "c", "3").AddChildNode("b", "d", "4").AddChildNode("d", "e", "5");
            Assert.AreEqual(("", "a1()", "a1(b2(d4(e5()))c3())"), (Show(none), Show(root), Show(tree)));
            Assert.AreEqual("x9(a1())", Show(root.AddParentNode("a", "x", "9")));
            Assert.AreEqual("a1(b2(d9(e5()))c3())", Show(tree.SetNode("d", "9")));
            Assert.AreEqual("b2(d4(e5()))", Show(tree.GetSubTree("b")));
            Assert.AreEqual(Show(tree), Show(tree.GetSubTree("a")));
            Assert.AreEqual("a1(b2(d4(e5()))c3(x9(y8()z7())))", Show(tree.AddSubTree("c", none.AddNode("x", "9").AddChildNode("x", "y", "8").AddChildNode("x", "z", "7"))));
            Assert.AreEqual("a!1(b!2(d!4(e!5()))c!3())", Show(tree.WithKeys(k => k + "!")));
            Assert.ThrowsException<ArgumentException>(() => tree.WithKeys(_ => "same"));

            // Whatever would not be a tree
            Assert.ThrowsException<ArgumentException>(() => tree.AddNode("a", "9"));
            Assert.ThrowsException<ArgumentException>(() => tree.AddNode("a", "1"));
            var two = root.AddNode("b", "2");
            foreach (var (source, child, parent, message) in new[]
            {
                (two, "b", "x", "Referenced node was not found"), (two, "x", "a", "Referenced node was not found"), (two, "a", "a", "The parent is below the child"),
                (tree, "a", "e", "The parent is below the child"), (tree, "e", "a", "The child already has a parent"), (tree, "e", "d", "The child already has a parent"),
            })
            {
                Assert.AreEqual(message, Assert.ThrowsException<ArgumentException>(() => source.AddEdge(child, parent)).Message);
            }
        }

        [TestMethod]
        public void EveryPartOfATreeIsFound()
        {
            var none = ImmutableTree<string, string>.Empty;
            var tree = none.AddNode("a", "1").AddChildNode("a", "b", "2").AddChildNode("a", "c", "3").AddChildNode("b", "d", "4");
            var two = none.AddNode("a", "1").AddNode("b", "2");
            Assert.AreEqual(("a", "a", "1", "1"), (tree.GetRootKey(), tree.GetRootKeyOrDefault(), tree.GetRootNode(), tree.GetRootNodeOrDefault()));
            Assert.IsNull(none.GetRootKeyOrDefault() ?? none.GetRootNodeOrDefault());
            Assert.ThrowsException<InvalidOperationException>(none.GetRootKey);
            Assert.ThrowsException<InvalidOperationException>(two.GetRootKey);
            Assert.ThrowsException<InvalidOperationException>(two.GetRootKeyOrDefault);
            Assert.ThrowsException<InvalidOperationException>(two.GetRootNodeOrDefault);

            Assert.AreEqual(("4", "4", null), (tree.GetNode("d"), tree.TryGetNode("d"), tree.TryGetNode("x")));
            Assert.ThrowsException<KeyNotFoundException>(() => tree.GetNode("x"));

            Assert.AreEqual(("bc", "23", ""), (string.Concat(tree.GetChildNodeKeys("a")), string.Concat(tree.GetChildNodes("a")), string.Concat(tree.GetChildNodeKeys("d"))));
            Assert.AreEqual(("d", "4", "d", null), (tree.GetSingleChildNodeKey("b"), tree.GetSingleChildNode("b"), tree.GetSingleOrDefaultChildNodeKey("b"), tree.GetSingleOrDefaultChildNodeKey("d")));
            Assert.ThrowsException<InvalidOperationException>(() => tree.GetSingleChildNodeKey("a"));
            Assert.ThrowsException<InvalidOperationException>(() => tree.GetSingleChildNodeKey("d"));
            Assert.ThrowsException<InvalidOperationException>(() => tree.GetSingleOrDefaultChildNodeKey("a"));

            Assert.AreEqual(("b", "2", null), (tree.GetParentKey("d"), tree.TryGetParentNode("d"), tree.TryGetParentNode("a")));
            Assert.ThrowsException<InvalidOperationException>(() => tree.GetParentKey("a"));
            Assert.IsTrue(tree.TryGetParentKey("d", out var parent));
            Assert.IsFalse(tree.TryGetParentKey("a", out var missing));
            Assert.AreEqual(("b", null), (parent, missing));

            // The first from the start, going down before going across
            foreach (var (wanted, start, expected) in new[] { ("ab", "a", "a"), ("cd", "a", "d"), ("c", "a", "c"), ("c", "b", null), ("a", "b", null) })
            {
                Assert.AreEqual(expected != null, tree.TryFind(wanted.Contains, start, out var found));
                Assert.AreEqual(expected ?? start, found);
            }
        }

        [TestMethod]
        public void EveryKindOfSequenceIsReadInOrder()
        {
            string?[] texts = ["b", null, "a"];
            int?[] numbers = [2, null, 1];
            Assert.AreEqual(("ba", "21"), (string.Concat(texts.WhereNotNull()), string.Concat(numbers.WhereNotNull())));
            Assert.AreEqual(("b", "2"), (string.Concat(texts[..1].NotNull()), string.Concat(numbers[..1].NotNull())));
            Assert.ThrowsException<InvalidOperationException>(() => texts.NotNull().ToList());
            Assert.ThrowsException<InvalidOperationException>(() => numbers.NotNull().ToList());

            Assert.AreEqual(("aB", "Ba"), (Order(false), Order(true)));
            Assert.AreEqual(("Ba", "aB"), (Order(false, StringComparer.Ordinal), Order(true, StringComparer.Ordinal)));
            static string Order(bool descending, StringComparer? comparer = null)
            {
                return string.Concat(ImmutableList.Create("B", "a").OrderByDirection(t => t, descending, comparer ?? StringComparer.OrdinalIgnoreCase));
            }

#pragma warning disable RCS1196 // Reason: Linq has a method with the same name, and that would be called instead.
            var dictionary = EnumerableExtensions.ToDictionary(ImmutableDictionary<string, int>.Empty.Add("a", 1).Add("b", 2));
#pragma warning restore RCS1196
            Assert.AreEqual((2, 1, 2), (dictionary.Count, dictionary["a"], dictionary["b"]));

            // Whether a batch is full is decided by CollectionDecision.dfy
            foreach (var (count, size, expected) in new[] { (0, 2, ""), (1, 2, "1"), (2, 2, "12"), (3, 2, "12 3"), (4, 2, "12 34"), (2, 1, "1 2"), (2, 0, "1 2") })
            {
                var items = Enumerable.Range(1, count);
                Assert.AreEqual(expected, string.Join(" ", items.ToListBatches(size).ToList().Select(b => string.Concat(b))));
                Assert.AreEqual(expected, string.Join(" ", items.ToImmutableListBatches(size).ToList().Select(b => string.Concat(b))));
            }
        }

        [TestMethod]
        public void EveryDifferenceBetweenTwoCollectionsIsFound()
        {
            var sets = ImmutableHashSet.Create("a", "b").CompareTo(ImmutableHashSet.Create("b", "c"));
            Assert.AreEqual(("b", "a", "c"), (string.Concat(sets.Match), string.Concat(sets.OnlyIn1), string.Concat(sets.OnlyIn2)));

            var first = ImmutableDictionary<string, int>.Empty.Add("a", 1).Add("b", 2).Add("c", 3);
            var second = ImmutableDictionary<string, string>.Empty.Add("b", "2").Add("c", "9").Add("d", "4");
            var result = first.CompareTo(second, v => $"{v}", v => v);
            Assert.AreEqual(("[b, 2]", "[c, (3, 9)]", "[a, 1]", "[d, 4]"), (string.Concat(result.Match), string.Concat(result.Different), string.Concat(result.OnlyIn1), string.Concat(result.OnlyIn2)));
        }
    }
}
