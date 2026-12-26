using System;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Tests
{
    [TestClass]
    public sealed class GraphlessDBIdempotentRequestMismatchExceptionTests
    {
        [TestMethod]
        public void ConstructorWithNoParametersCreatesException()
        {
            var exception = new GraphlessDBIdempotentRequestMismatchException();
            Assert.IsNotNull(exception);
            Assert.IsNull(exception.InnerException);
        }

        [TestMethod]
        public void ConstructorWithMessageSetsMessageProperty()
        {
            var message = "Test message";
            var exception = new GraphlessDBIdempotentRequestMismatchException(message);
            Assert.AreEqual(message, exception.Message);
            Assert.IsNull(exception.InnerException);
        }

        [TestMethod]
        public void ConstructorWithMessageAndInnerExceptionSetsProperties()
        {
            var message = "Test message";
            var innerException = new InvalidOperationException("Inner exception");
            var exception = new GraphlessDBIdempotentRequestMismatchException(message, innerException);
            Assert.AreEqual(message, exception.Message);
            Assert.AreEqual(innerException, exception.InnerException);
        }
    }
}
