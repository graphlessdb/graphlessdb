/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Linq;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Storage.Tests
{
    [TestClass]
    public sealed class RDFTripleKeyWithPartitionTests
    {
        // As the stores sort them, which is as UTF-8. In UTF-16, characters from U+10000 come before U+E000.
        [TestMethod]
        public void Bug144KeysAreSortedAsTheStoresSortThem()
        {
            string[] texts = ["", "a", "a#", "b", "\ud7ff", "\ue000", "\uffff", "\U00010000", "\U0001F600"];
            for (var i = 0; i < texts.Length; i++)
            {
                for (var j = 0; j < texts.Length; j++)
                {
                    foreach (var (left, right) in Keys(texts[i]).Zip(Keys(texts[j])))
                    {
                        Assert.AreEqual(Math.Sign(i - j), Math.Sign(left.CompareTo(right)));
                        Assert.AreEqual(i < j, left < right);
                        Assert.AreEqual(i > j, left > right);
                        Assert.AreEqual(i <= j, left <= right);
                        Assert.AreEqual(i >= j, left >= right);
                    }
                }
            }

            // The first part that differs decides, whatever comes after it
            Assert.IsTrue(new RDFTripleKeyWithPartition("a", "b", "b") < new RDFTripleKeyWithPartition("b", "a", "a"));
            Assert.IsTrue(new RDFTripleKeyWithPartition("b", "a", "a") > new RDFTripleKeyWithPartition("a", "b", "b"));
            Assert.IsTrue(new RDFTripleKeyWithPartition("s", "a", "b") < new RDFTripleKeyWithPartition("s", "b", "a"));
            Assert.IsTrue(new RDFTripleKeyWithPartition("s", "b", "a") > new RDFTripleKeyWithPartition("s", "a", "b"));

            // Nothing comes before any key
            Assert.IsTrue(new RDFTripleKeyWithPartition("a", "a", "a").CompareTo(null) > 0);

            static RDFTripleKeyWithPartition[] Keys(string a)
            {
                return [new RDFTripleKeyWithPartition(a, "p", "q"), new RDFTripleKeyWithPartition("s", a, "q"), new RDFTripleKeyWithPartition("s", "p", a)];
            }
        }

        [TestMethod]
        public void CanCompareToWithEqualKeys()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1.CompareTo(key2);

            Assert.AreEqual(0, result);
        }

        [TestMethod]
        public void CanCompareToWithLessThanBySubject()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");

            var result = key1.CompareTo(key2);

            Assert.IsTrue(result < 0);
        }

        [TestMethod]
        public void CanCompareToWithGreaterThanBySubject()
        {
            var key1 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1.CompareTo(key2);

            Assert.IsTrue(result > 0);
        }

        [TestMethod]
        public void CanCompareToWithLessThanByPredicate()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate2", "partition1");

            var result = key1.CompareTo(key2);

            Assert.IsTrue(result < 0);
        }

        [TestMethod]
        public void CanCompareToWithGreaterThanByPredicate()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate2", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1.CompareTo(key2);

            Assert.IsTrue(result > 0);
        }

        [TestMethod]
        public void CanCompareToWithLessThanByPartition()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition2");

            var result = key1.CompareTo(key2);

            Assert.IsTrue(result < 0);
        }

        [TestMethod]
        public void CanCompareToWithGreaterThanByPartition()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition2");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1.CompareTo(key2);

            Assert.IsTrue(result > 0);
        }

        [TestMethod]
        public void CanCompareToWithNull()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1.CompareTo(null);

            Assert.IsTrue(result > 0);
        }

        [TestMethod]
        public void CanUseLessThanOperator()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");

            var result = key1 < key2;

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void CanUseLessThanOperatorReturnsFalse()
        {
            var key1 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1 < key2;

            Assert.IsFalse(result);
        }

        [TestMethod]
        public void CanUseGreaterThanOperator()
        {
            var key1 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1 > key2;

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void CanUseGreaterThanOperatorReturnsFalse()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");

            var result = key1 > key2;

            Assert.IsFalse(result);
        }

        [TestMethod]
        public void CanUseLessThanOrEqualOperator()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");

            var result = key1 <= key2;

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void CanUseLessThanOrEqualOperatorWithEqualKeys()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1 <= key2;

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void CanUseLessThanOrEqualOperatorReturnsFalse()
        {
            var key1 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1 <= key2;

            Assert.IsFalse(result);
        }

        [TestMethod]
        public void CanUseGreaterThanOrEqualOperator()
        {
            var key1 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1 >= key2;

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void CanUseGreaterThanOrEqualOperatorWithEqualKeys()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");

            var result = key1 >= key2;

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void CanUseGreaterThanOrEqualOperatorReturnsFalse()
        {
            var key1 = new RDFTripleKeyWithPartition("subject1", "predicate1", "partition1");
            var key2 = new RDFTripleKeyWithPartition("subject2", "predicate1", "partition1");

            var result = key1 >= key2;

            Assert.IsFalse(result);
        }
    }
}
