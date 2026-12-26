/*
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
        private static readonly string[] s_characters = ["a", "b", "#", "\u00e9", "\ud7ff", "\ue000", "\uffff", "\U00010000", "\U0001F600", "\U0010FFFF"];

        // Verification/KeyText.dfy proves this for one character
        [TestMethod]
        public void SortsAsTheBytesDo()
        {
            var random = new Random(73);
            string Next()
            {
                return string.Concat(Enumerable.Range(0, random.Next(4)).Select(_ => s_characters[random.Next(s_characters.Length)]));
            }

            for (var i = 0; i < 20000; i++)
            {
                var (a, b) = (Next(), Next());
                var expected = Encoding.UTF8.GetBytes(a).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(b));
                Assert.AreEqual(Math.Sign(expected), Math.Sign(Utf8Text.Comparer.Compare(a, b)), $"{a} and {b}");
            }
        }

        // Around each limit where the order of units changes, and with none, one or more before it
        [TestMethod]
        public void EveryCaseOfTwoTextsIsCompared()
        {
            string?[] ordered = [null, "", "a", "a\ud7ff", "a\ue000", "a\uffff", "a\U00010000", "a\U00010000b", "a\U0010FFFF", "b"];
            for (var i = 0; i < ordered.Length; i++)
            {
                for (var j = 0; j < ordered.Length; j++)
                {
                    Assert.AreEqual(Math.Sign(i - j), Math.Sign(Utf8Text.Comparer.Compare(ordered[i], ordered[j])), $"{i} and {j}");
                }
            }
        }

        // Not test data, as MSTest would change them
        [TestMethod]
        public void EveryHalfOfACharacterIsReplaced()
        {
            foreach (var (value, expected) in new[]
            {
                ("", ""), ("a", "a"), ("\ud83d", "\ufffd"), ("a\udc00", "a\ufffd"), ("\ude00\ud83d", "\ufffd\ufffd"),
                ("\ud83d\ude00\ud7ff\ue000", "\ud83d\ude00\ud7ff\ue000"),
            })
            {
                Assert.AreEqual(expected, Utf8Text.ToWellFormed(value));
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
        [DataRow("a\U0001F600", 3, "a\U0001F600")]
        [DataRow("", 1, "")]
        [DataRow("a\U0001F600b", 3, "a\U0001F600")]
        public void TruncateKeepsWholeCharacters(string value, int length, string expected)
        {
            Assert.AreEqual(expected, Utf8Text.Truncate(value, length));
        }
    }
}
