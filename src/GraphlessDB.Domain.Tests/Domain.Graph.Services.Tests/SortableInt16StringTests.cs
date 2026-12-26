using System;
using System.Linq;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Services.Tests
{
    [TestClass]
    public sealed class SortableInt16StringTests
    {
        [TestMethod]
        public void CanStringSortNumbers()
        {
            var expected = new short[] { short.MinValue, -1000, -500, -10, -5, 0, 5, 10, 500, 1000, short.MaxValue };

            var stringNumbers = expected
                .Select(SortableInt16String.ToString)
                .ToArray();

            var sortedStringNumbers = stringNumbers
                .ToArray();

            Array.Sort(sortedStringNumbers, StringComparer.Ordinal);

            var actual = sortedStringNumbers
                .Select(SortableInt16String.ToInt16)
                .ToArray();

            for (var i = 0; i < expected.Length; i++)
            {
                Assert.AreEqual(expected[i], actual[i]);
            }
        }
    }
}
