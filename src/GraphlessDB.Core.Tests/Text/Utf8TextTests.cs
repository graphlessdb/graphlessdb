/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Linq;
using System.Text;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Text.Tests
{
    [TestClass]
    public sealed class Utf8TextTests
    {
        private static readonly string[] Characters = ["a", "b", "#", "\u00e9", "\ud7ff", "\ue000", "\uffff", "\U00010000", "\U0001F600", "\U0010FFFF"];

        // Verification/KeyText.dfy proves this for one character
        [TestMethod]
        public void SortsAsTheBytesDo()
        {
            var random = new Random(73);
            string Next() => string.Concat(Enumerable.Range(0, random.Next(4)).Select(_ => Characters[random.Next(Characters.Length)]));
            for (var i = 0; i < 20000; i++)
            {
                var (a, b) = (Next(), Next());
                var expected = Encoding.UTF8.GetBytes(a).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(b));
                Assert.AreEqual(Math.Sign(expected), Math.Sign(Utf8Text.Comparer.Compare(a, b)), $"{a} and {b}");
            }
        }

        [TestMethod]
        public void HalfACharacterIsReplaced()
        {
            Assert.AreEqual("a\ufffdb", Utf8Text.ToWellFormed("a\ud83db"));
            Assert.AreEqual("a\U0001F600", Utf8Text.ToWellFormed("a\U0001F600"));
        }

        [TestMethod]
        [DataRow("abc", 3, "abc")]
        [DataRow("abc", 2, "ab")]
        [DataRow("a\U0001F600", 2, "a")]
        [DataRow("a\U0001F600b", 3, "a\U0001F600")]
        public void TruncateKeepsWholeCharacters(string value, int length, string expected)
        {
            Assert.AreEqual(expected, Utf8Text.Truncate(value, length));
        }
    }
}
