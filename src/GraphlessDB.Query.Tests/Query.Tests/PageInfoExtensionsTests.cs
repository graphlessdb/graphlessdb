using GraphlessDB.Domain.Graph;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Tests
{
    [TestClass]
    public sealed class PageInfoExtensionsTests
    {
        [TestMethod]
        public void GetNullableStartCursorReturnsNullWhenStartCursorIsNull()
        {
            var pageInfo = new PageInfo(false, false, null!, string.Empty);

            var result = pageInfo.GetNullableStartCursor();

            Assert.IsNull(result);
        }

        [TestMethod]
        public void GetNullableStartCursorReturnsNullWhenStartCursorIsEmpty()
        {
            var pageInfo = new PageInfo(false, false, string.Empty, string.Empty);

            var result = pageInfo.GetNullableStartCursor();

            Assert.IsNull(result);
        }

        [TestMethod]
        public void GetNullableStartCursorReturnsValueWhenStartCursorHasValue()
        {
            var pageInfo = new PageInfo(false, false, "cursor1", string.Empty);

            var result = pageInfo.GetNullableStartCursor();

            Assert.IsNotNull(result);
            Assert.AreEqual("cursor1", result);
        }

        [TestMethod]
        public void GetNullableEndCursorReturnsNullWhenEndCursorIsNull()
        {
            var pageInfo = new PageInfo(false, false, string.Empty, null!);

            var result = pageInfo.GetNullableEndCursor();

            Assert.IsNull(result);
        }

        [TestMethod]
        public void GetNullableEndCursorReturnsNullWhenEndCursorIsEmpty()
        {
            var pageInfo = new PageInfo(false, false, string.Empty, string.Empty);

            var result = pageInfo.GetNullableEndCursor();

            Assert.IsNull(result);
        }

        [TestMethod]
        public void GetNullableEndCursorReturnsValueWhenEndCursorHasValue()
        {
            var pageInfo = new PageInfo(false, false, string.Empty, "cursor2");

            var result = pageInfo.GetNullableEndCursor();

            Assert.IsNotNull(result);
            Assert.AreEqual("cursor2", result);
        }
    }
}
