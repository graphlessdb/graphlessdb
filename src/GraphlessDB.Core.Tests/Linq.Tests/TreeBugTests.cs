/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using GraphlessDB.Collections;
using GraphlessDB.Collections.Immutable;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Linq.Tests
{
    /// <summary>
    /// One test for each bug found in the core helpers. See src/Verification/BUGS.md.
    /// </summary>
    [TestClass]
    public sealed class TreeBugTests
    {
        // Text cannot be sorted by this key, and every key has the same hash
        private sealed record Key(string Name)
        {
            public override int GetHashCode()
            {
                return 1;
            }
        }

        private static ImmutableTree<string, string> Tree(params string[] nodes)
        {
            return nodes
            .Aggregate(ImmutableTree<string, string>.Empty, (tree, node) => tree.AddNode(node, node));
        }

        private static bool AreEqual(object? x, object? y)
        {
            return ImmutableStructuralEqualityComparer.Default.Equals(x, y);
        }

        [TestMethod]
        public void Bug109TreesWithDifferentNodesAreDifferent()
        {
            var tree = ImmutableTree<string, string>.Empty.AddNode("1", "a");
            Assert.AreNotEqual(tree, ImmutableTree<string, string>.Empty.AddNode("1", "b"));
            Assert.AreEqual(tree, ImmutableTree<string, string>.Empty.AddNode("1", "a"));

            var parents = Tree("a", "b", "c");
            Assert.AreNotEqual(parents.AddEdge("c", "a").AddEdge("b", "a"), parents.AddEdge("c", "b").AddEdge("b", "a"));
        }

        [TestMethod]
        public void Bug109AnythingCanBeCompared()
        {
            var one = ImmutableDictionary<Key, int>.Empty.Add(new Key("a"), 1).Add(new Key("b"), 2);
            var same = ImmutableDictionary<Key, int>.Empty.Add(new Key("b"), 2).Add(new Key("a"), 1);
            Assert.IsTrue(AreEqual(one, same));
            Assert.AreEqual(ImmutableStructuralEqualityComparer.Default.GetHashCode(one), ImmutableStructuralEqualityComparer.Default.GetHashCode(same));
            Assert.IsFalse(AreEqual(one, one.SetItem(new Key("a"), 3)));
            Assert.IsFalse(AreEqual(one.Remove(new Key("b")), one));
            Assert.IsFalse(AreEqual(one, "text"));
            Assert.IsFalse(AreEqual(ImmutableList.Create(1), "text"));
            Assert.IsTrue(AreEqual(Tree("a").Nodes, Tree("a").Nodes));
            Assert.IsTrue(AreEqual(
                ImmutableDictionary<string, string?>.Empty.Add("a", null),
                ImmutableDictionary<string, string?>.Empty.Add("a", null)));
        }

        [TestMethod]
        [DataRow("b", "c", DisplayName = "A second parent")]
        [DataRow("b", "a", DisplayName = "The same edge again")]
        [DataRow("a", "b", DisplayName = "A cycle")]
        [DataRow("c", "c", DisplayName = "Its own parent")]
        public void Bug111EdgesThatWouldNotLeaveATreeAreRefused(string child, string parent)
        {
            var tree = Tree("a", "b", "c").AddEdge("b", "a");
            Assert.ThrowsException<ArgumentException>(() => tree.AddEdge(child, parent));
        }

        [TestMethod]
        public void Bug111KeysOfAnAddedTreeMustBeNew()
        {
            var tree = Tree("a", "b").AddEdge("b", "a");
            Assert.ThrowsException<ArgumentException>(() => tree.AddSubTree("a", Tree("b")));
            Assert.ThrowsException<ArgumentException>(() => tree.AddNode("b", "b"));
        }

        [TestMethod]
        public void Bug112DictionariesAreEqualHoweverTheyWereMade()
        {
            var one = ImmutableDictionary<Key, string?>.Empty.Add(new Key("a"), "1").Add(new Key("b"), null).ToImmutableDictionarySequence();
            var same = ImmutableDictionary<Key, string?>.Empty.Add(new Key("b"), null).Add(new Key("a"), "1").ToImmutableDictionarySequence();
            Assert.AreEqual(one, same);
            Assert.AreEqual(one.GetHashCode(), same.GetHashCode());
            Assert.AreNotEqual(one, one.Items.SetItem(new Key("b"), "2").ToImmutableDictionarySequence());
            Assert.AreNotEqual(one, one.Items.Remove(new Key("b")).ToImmutableDictionarySequence());
        }

        [TestMethod]
        public void Bug113EmptyTreeWithNumbersAsKeysHasNoRoot()
        {
            Assert.IsNull(ImmutableTree<int, string>.Empty.GetRootNodeOrDefault());
            Assert.AreEqual("a", ImmutableTree<int, string>.Empty.AddNode(0, "a").GetRootNodeOrDefault());
        }

        /// <summary>
        /// Makes random trees, and compares them with a list of parents, as Trees.dfy does.
        /// </summary>
        [TestMethod]
        public void RandomTreesAreAsTheProofSays()
        {
            for (var seed = 0; seed < 500; seed++)
            {
#pragma warning disable CA5394 // Do not use insecure randomness
                var random = new Random(seed);
                var names = Enumerable.Range(0, random.Next(1, 9)).Select(i => $"n{i}").ToArray();
                var tree = Tree(names);
                var parents = new Dictionary<string, string>();
                var children = names.ToDictionary(n => n, _ => new List<string>());
                for (var i = 0; i < 20; i++)
                {
                    var (child, parent) = (names[random.Next(names.Length)], names[random.Next(names.Length)]);
#pragma warning restore CA5394 // Do not use insecure randomness
                    if (parents.ContainsKey(child) || PathToRoot(parents, parent).Contains(child))
                    {
                        Assert.ThrowsException<ArgumentException>(() => tree.AddEdge(child, parent));
                        continue;
                    }

                    tree = tree.AddEdge(child, parent);
                    parents.Add(child, parent);
                    children[parent].Add(child);
                }

                foreach (var name in names)
                {
                    Assert.AreEqual(parents.ContainsKey(name), tree.TryGetParentKey(name, out var parentKey));
                    Assert.AreEqual(parents.GetValueOrDefault(name), parentKey);
                    CollectionAssert.AreEqual(children[name], tree.GetChildNodeKeys(name));

                    var below = names.Where(n => PathToRoot(parents, n).Contains(name)).ToList();
                    var subTree = tree.GetSubTree(name);
                    CollectionAssert.AreEquivalent(below, subTree.Nodes.ByKey.Keys.ToList());
                    Assert.AreEqual(name, subTree.GetRootKey());
                    foreach (var other in names)
                    {
                        Assert.AreEqual(below.Contains(other), tree.TryFind(k => k == other, name, out var found));
                        Assert.AreEqual(below.Contains(other) ? other : name, below.Contains(other) ? found : name);
                    }

                    // Added to itself with other keys, it is there twice
                    var copy = subTree.WithKeys(k => k + "'");
                    Assert.AreEqual(subTree, copy.WithKeys(k => k.TrimEnd('\'')));
                    Assert.AreEqual(copy, tree.AddSubTree(name, copy).GetSubTree(name + "'"));
                    if (parents.Count == names.Length - 1)
                    {
                        Assert.AreEqual(tree.GetRootKey(), tree.AddSubTree(name, copy).GetRootKey());
                    }
                }
            }
        }

        private static List<string> PathToRoot(Dictionary<string, string> parents, string name)
        {
            var path = new List<string> { name };
            while (parents.TryGetValue(path[^1], out var parent))
            {
                path.Add(parent);
            }

            return path;
        }
    }
}
