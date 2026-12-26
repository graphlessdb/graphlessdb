using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    [TestClass]
    public sealed class EmptyGraphQueryablePropertyServiceTests
    {
        [TestMethod]
        public void IsQueryablePropertyReturnsFalseForAnyTypeName()
        {
            var service = new EmptyGraphQueryablePropertyService();
            var result = service.IsQueryableProperty("User", "Name");
            Assert.IsFalse(result);
        }

        [TestMethod]
        public void IsQueryablePropertyReturnsFalseForEmptyTypeName()
        {
            var service = new EmptyGraphQueryablePropertyService();
            var result = service.IsQueryableProperty(string.Empty, "Name");
            Assert.IsFalse(result);
        }

        [TestMethod]
        public void IsQueryablePropertyReturnsFalseForEmptyPropertyName()
        {
            var service = new EmptyGraphQueryablePropertyService();
            var result = service.IsQueryableProperty("User", string.Empty);
            Assert.IsFalse(result);
        }
    }
}
