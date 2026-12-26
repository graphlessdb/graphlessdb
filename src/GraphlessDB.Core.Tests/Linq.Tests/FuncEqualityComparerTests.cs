/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using GraphlessDB.Collections.Generic;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Linq.Tests
{
    [TestClass]
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1707:Identifiers should not contain underscores", Justification = "Test method names are more readable with underscores")]
    public sealed class FuncEqualityComparerTests
    {
        [TestMethod]
        public void ConstructorWithBothParametersStoresComparerAndHash()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            static int Hash(string x)
            {
                return x?.GetHashCode(StringComparison.Ordinal) ?? 0;
            }

            var equalityComparer = new FuncEqualityComparer<string>(Comparer, Hash);

            Assert.IsNotNull(equalityComparer);
        }

        [TestMethod]
        public void ConstructorWithOnlyComparerUsesDefaultHash()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            var equalityComparer = new FuncEqualityComparer<string>(Comparer);

            Assert.IsNotNull(equalityComparer);
        }

        [TestMethod]
        public void EqualsReturnsTrueWhenComparerReturnsTrue()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            var equalityComparer = new FuncEqualityComparer<string>(Comparer);

            var result = equalityComparer.Equals("test", "test");

            Assert.IsTrue(result);
        }

        [TestMethod]
        public void EqualsReturnsFalseWhenComparerReturnsFalse()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            var equalityComparer = new FuncEqualityComparer<string>(Comparer);

            var result = equalityComparer.Equals("test", "different");

            Assert.IsFalse(result);
        }

        [TestMethod]
        public void GetHashCodeReturnsHashFromProvidedFunction()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            static int Hash(string x)
            {
                return x.Length * 2;
            }

            var equalityComparer = new FuncEqualityComparer<string>(Comparer, Hash);

            var result = equalityComparer.GetHashCode("test");

            Assert.AreEqual(8, result);
        }

        [TestMethod]
        public void GetHashCodeReturnsZeroWhenUsingConstructorWithoutHash()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            var equalityComparer = new FuncEqualityComparer<string>(Comparer);

            var result = equalityComparer.GetHashCode("test");

            Assert.AreEqual(0, result);
        }

        [TestMethod]
        public void EqualsWorksWithNullValues()
        {
            static bool Comparer(string? x, string? y)
            {
                return x == y;
            }

            var equalityComparer = new FuncEqualityComparer<string?>(Comparer);

            var resultBothNull = equalityComparer.Equals(null, null);
            var resultOneNull = equalityComparer.Equals(null, "test");
            var resultOtherNull = equalityComparer.Equals("test", null);

            Assert.IsTrue(resultBothNull);
            Assert.IsFalse(resultOneNull);
            Assert.IsFalse(resultOtherNull);
        }

        [TestMethod]
        public void EqualsUsesCustomComparerLogic()
        {
            static bool Comparer(string? x, string? y)
            {
                return string.Equals(x, y, StringComparison.OrdinalIgnoreCase);
            }

            var equalityComparer = new FuncEqualityComparer<string?>(Comparer);

            var result = equalityComparer.Equals("TEST", "test");

            Assert.IsTrue(result);
        }
    }
}
