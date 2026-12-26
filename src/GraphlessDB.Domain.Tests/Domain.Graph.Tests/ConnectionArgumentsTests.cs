using System;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Tests
{
    [TestClass]
    public sealed class ConnectionArgumentsTests
    {
        #region Constructor Validation Tests

        [TestMethod]
        [ExpectedException(typeof(ArgumentException))]
        public void ConstructorBothFirstAndLastSpecifiedThrowsArgumentException()
        {
            _ = new ConnectionArguments(first: 10, last: 10);
        }

        [TestMethod]
        [ExpectedException(typeof(ArgumentException))]
        public void ConstructorNeitherFirstNorLastSpecifiedThrowsArgumentException()
        {
            _ = new ConnectionArguments();
        }

        [TestMethod]
        [ExpectedException(typeof(ArgumentException))]
        public void ConstructorBothAfterAndBeforeSpecifiedThrowsArgumentException()
        {
            _ = new ConnectionArguments(first: 10, after: "cursor1", before: "cursor2");
        }

        [TestMethod]
        public void ConstructorOnlyFirstParameterCreatesValidInstance()
        {
            var args = new ConnectionArguments(first: 10);

            Assert.AreEqual(10, args.First);
            Assert.IsNull(args.Last);
            Assert.IsNull(args.After);
            Assert.IsNull(args.Before);
        }

        [TestMethod]
        public void ConstructorOnlyLastParameterCreatesValidInstance()
        {
            var args = new ConnectionArguments(last: 10);

            Assert.IsNull(args.First);
            Assert.AreEqual(10, args.Last);
            Assert.IsNull(args.After);
            Assert.IsNull(args.Before);
        }

        [TestMethod]
        public void ConstructorFirstAndAfterParametersCreatesValidInstance()
        {
            var args = new ConnectionArguments(first: 10, after: "cursor1");

            Assert.AreEqual(10, args.First);
            Assert.AreEqual("cursor1", args.After);
            Assert.IsNull(args.Last);
            Assert.IsNull(args.Before);
        }

        [TestMethod]
        public void ConstructorLastAndBeforeParametersCreatesValidInstance()
        {
            var args = new ConnectionArguments(last: 10, before: "cursor1");

            Assert.IsNull(args.First);
            Assert.IsNull(args.After);
            Assert.AreEqual(10, args.Last);
            Assert.AreEqual("cursor1", args.Before);
        }

        #endregion

        #region Count() Method Tests

        [TestMethod]
        public void CountWhenFirstIsSetReturnsFirstValue()
        {
            var args = new ConnectionArguments(first: 25);

            var count = args.Count();

            Assert.AreEqual(25, count);
        }

        [TestMethod]
        public void CountWhenLastIsSetReturnsLastValue()
        {
            var args = new ConnectionArguments(last: 30);

            var count = args.Count();

            Assert.AreEqual(30, count);
        }

        #endregion

        #region Static Members Tests

        [TestMethod]
        public void DefaultIsInitializedWithCorrectValues()
        {
            var defaultArgs = ConnectionArguments.Default;

            Assert.IsNotNull(defaultArgs);
            Assert.AreEqual(25, defaultArgs.First);
            Assert.IsNull(defaultArgs.Last);
            Assert.IsNull(defaultArgs.After);
            Assert.IsNull(defaultArgs.Before);
        }

        [TestMethod]
        public void FirstOneIsInitializedWithCorrectValues()
        {
            var firstOne = ConnectionArguments.FirstOne;

            Assert.IsNotNull(firstOne);
            Assert.AreEqual(1, firstOne.First);
            Assert.IsNull(firstOne.Last);
            Assert.IsNull(firstOne.After);
            Assert.IsNull(firstOne.Before);
        }

        [TestMethod]
        public void FirstMaxIsInitializedWithCorrectValues()
        {
            var firstMax = ConnectionArguments.FirstMax;

            Assert.IsNotNull(firstMax);
            Assert.AreEqual(int.MaxValue, firstMax.First);
            Assert.IsNull(firstMax.Last);
            Assert.IsNull(firstMax.After);
            Assert.IsNull(firstMax.Before);
        }

        #endregion

        #region GetFirst() and GetLast() Tests

        [TestMethod]
        public void GetFirstWithValueOnlyCreatesValidInstance()
        {
            var args = ConnectionArguments.GetFirst(10);

            Assert.AreEqual(10, args.First);
            Assert.IsNull(args.After);
            Assert.IsNull(args.Last);
            Assert.IsNull(args.Before);
        }

        [TestMethod]
        public void GetFirstWithValueAndAfterCreatesValidInstance()
        {
            var args = ConnectionArguments.GetFirst(15, "cursor1");

            Assert.AreEqual(15, args.First);
            Assert.AreEqual("cursor1", args.After);
            Assert.IsNull(args.Last);
            Assert.IsNull(args.Before);
        }

        [TestMethod]
        public void GetLastWithValueOnlyCreatesValidInstance()
        {
            var args = ConnectionArguments.GetLast(20);

            Assert.IsNull(args.First);
            Assert.IsNull(args.After);
            Assert.AreEqual(20, args.Last);
            Assert.IsNull(args.Before);
        }

        [TestMethod]
        public void GetLastWithValueAndBeforeCreatesValidInstance()
        {
            var args = ConnectionArguments.GetLast(25, "cursor2");

            Assert.IsNull(args.First);
            Assert.IsNull(args.After);
            Assert.AreEqual(25, args.Last);
            Assert.AreEqual("cursor2", args.Before);
        }

        #endregion
    }
}
