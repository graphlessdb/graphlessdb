using System;
using System.Collections.Immutable;
using System.Linq;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using GraphlessDB.Tests;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Tests
{
    [TestClass]
    public sealed class ConnectionExtensionsTests
    {
        private static User CreateTestUser(string username)
        {
            return User.New(username);
        }

        private static Car CreateTestCar(string model)
        {
            return Car.New(model);
        }

        private static RelayEdge<T> CreateRelayEdge<T>(T node, string cursor)
        {
            return new RelayEdge<T>(cursor, node);
        }

        private static Connection<RelayEdge<T>, T> CreateConnection<T>(params RelayEdge<T>[] edges)
        {
            var edgesList = edges.ToImmutableList();
            var pageInfo = new PageInfo(
                false,
                false,
                edgesList.FirstOrDefault()?.Cursor ?? string.Empty,
                edgesList.LastOrDefault()?.Cursor ?? string.Empty);
            return new Connection<RelayEdge<T>, T>(edgesList, pageInfo);
        }

        #region AsType Tests

        [TestMethod]
        public void AsTypeNodeConnectionConvertsToTypedConnection()
        {
            var user = CreateTestUser("testuser");
            var edge = CreateRelayEdge<INode>(user, "cursor1");
            var connection = CreateConnection(edge);

            var result = connection.AsType<User>();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual(user.Username, result.Edges[0].Node.Username);
        }

        [TestMethod]
        public void AsTypeEdgeConnectionConvertsToTypedConnection()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge = UserLikesUserEdge.New(user1, user2);
            var relayEdge = CreateRelayEdge<IEdge>(edge, "cursor1");
            var connection = new Connection<RelayEdge<IEdge>, IEdge>(
                [relayEdge],
                new PageInfo(false, false, "cursor1", "cursor1"));

            var result = connection.AsType<UserLikesUserEdge>();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual(edge.LikedByUsername, result.Edges[0].Node.LikedByUsername);
        }

        [TestMethod]
        public void AsTypeEmptyConnectionReturnsEmptyTypedConnection()
        {
            var connection = new Connection<RelayEdge<INode>, INode>(
                [],
                PageInfo.Empty);

            var result = connection.AsType<User>();

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        #endregion

        #region FromCursorInclusive Tests

        [TestMethod]
        public void FromCursorInclusiveValidCursorReturnsEdgesFromCursor()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            var result = connection.FromCursorInclusive("cursor2");

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
            Assert.AreEqual("cursor3", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void FromCursorInclusiveFirstCursorReturnsAllEdges()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.FromCursorInclusive("cursor1");

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        public void FromCursorInclusiveLastCursorReturnsLastEdge()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.FromCursorInclusive("cursor2");

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorInclusiveDuplicateCursorsThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            connection.FromCursorInclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorInclusiveCursorNotFoundThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            connection.FromCursorInclusive("nonexistent");
        }

        #endregion

        #region FromCursorExclusive Tests

        [TestMethod]
        public void FromCursorExclusiveValidCursorReturnsEdgesAfterCursor()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            var result = connection.FromCursorExclusive("cursor1");

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
            Assert.AreEqual("cursor3", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void FromCursorExclusiveLastCursorReturnsEmpty()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.FromCursorExclusive("cursor2");

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorExclusiveDuplicateCursorsThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            connection.FromCursorExclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorExclusiveCursorNotFoundThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            connection.FromCursorExclusive("nonexistent");
        }

        #endregion

        #region ToCursorInclusive Tests

        [TestMethod]
        public void ToCursorInclusiveValidCursorReturnsEdgesToCursor()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            var result = connection.ToCursorInclusive("cursor2");

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual("cursor2", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void ToCursorInclusiveFirstCursorReturnsFirstEdge()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.ToCursorInclusive("cursor1");

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
        }

        [TestMethod]
        public void ToCursorInclusiveLastCursorReturnsAllEdges()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.ToCursorInclusive("cursor2");

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorInclusiveDuplicateCursorsThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            connection.ToCursorInclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorInclusiveCursorNotFoundThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            connection.ToCursorInclusive("nonexistent");
        }

        #endregion

        #region ToCursorExclusive Tests

        [TestMethod]
        public void ToCursorExclusiveValidCursorReturnsEdgesBeforeCursor()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            var result = connection.ToCursorExclusive("cursor3");

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual("cursor2", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void ToCursorExclusiveFirstCursorReturnsEmpty()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.ToCursorExclusive("cursor1");

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorExclusiveDuplicateCursorsThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            connection.ToCursorExclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorExclusiveCursorNotFoundThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            connection.ToCursorExclusive("nonexistent");
        }

        #endregion

        #region Single Tests

        [TestMethod]
        public void SingleConnectionWithOneEdgeReturnsSingleEdge()
        {
            var user = CreateTestUser("testuser");
            var connection = CreateConnection(CreateRelayEdge(user, "cursor1"));

            var result = connection.Single();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("testuser", result.Edges[0].Node.Username);
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void SingleConnectionWithMultipleEdgesThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            connection.Single();
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void SingleEmptyConnectionThrowsException()
        {
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            connection.Single();
        }

        #endregion

        #region SingleOrDefault Tests

        [TestMethod]
        public void SingleOrDefaultConnectionWithOneEdgeReturnsSingleEdge()
        {
            var user = CreateTestUser("testuser");
            var connection = CreateConnection(CreateRelayEdge(user, "cursor1"));

            var result = connection.SingleOrDefault();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("testuser", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public void SingleOrDefaultEmptyConnectionReturnsEmptyConnection()
        {
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            var result = connection.SingleOrDefault();

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void SingleOrDefaultConnectionWithMultipleEdgesThrowsException()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            connection.SingleOrDefault();
        }

        #endregion

        #region Select Tests

        [TestMethod]
        public void SelectWithSelectorTransformsNodes()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.Select(edge => new RelayEdge<Car>(edge.Cursor, CreateTestCar(edge.Node.Username)));

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Model);
            Assert.AreEqual("user2", result.Edges[1].Node.Model);
        }

        [TestMethod]
        public void SelectWithIndexSelectorTransformsNodesWithIndex()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.Select((edge, index) =>
                new RelayEdge<Car>(edge.Cursor, CreateTestCar($"{edge.Node.Username}_{index}")));

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("user1_0", result.Edges[0].Node.Model);
            Assert.AreEqual("user2_1", result.Edges[1].Node.Model);
        }

        [TestMethod]
        public void SelectEmptyConnectionReturnsEmptyConnection()
        {
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            var result = connection.Select(edge => new RelayEdge<Car>(edge.Cursor, CreateTestCar("test")));

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        #endregion

        #region First Tests

        [TestMethod]
        public void FirstConnectionWithEdgesReturnsFirstEdge()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.First();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void FirstEmptyConnectionThrowsException()
        {
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            connection.First();
        }

        #endregion

        #region FirstOrDefault Tests

        [TestMethod]
        public void FirstOrDefaultConnectionWithEdgesReturnsFirstEdge()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.FirstOrDefault();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public void FirstOrDefaultEmptyConnectionReturnsEmptyConnection()
        {
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            var result = connection.FirstOrDefault();

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        #endregion

        #region Truncate Tests

        [TestMethod]
        public void TruncateEdgeCountLessThanPageSizeReturnsOriginalConnection()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));
            var page = ConnectionArguments.GetFirst(10);

            var result = connection.Truncate(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.IsFalse(result.PageInfo.HasNextPage);
        }

        [TestMethod]
        public void TruncateEdgeCountExceedsPageSizeReturnsTruncatedConnection()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(2);

            var result = connection.Truncate(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual("cursor2", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void TruncateWithAfterCursorSetsHasNextPageTrue()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(2, "cursor0");

            var result = connection.Truncate(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.IsTrue(result.PageInfo.HasNextPage);
        }

        [TestMethod]
        public void TruncateWithBeforeCursorSetsHasPreviousPageTrue()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetLast(2, "cursor5");

            var result = connection.Truncate(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.IsTrue(result.PageInfo.HasPreviousPage);
        }

        [TestMethod]
        public void TruncateExistingPageInfoHasNextPagePreservesHasNextPage()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = new Connection<RelayEdge<User>, User>(
                [CreateRelayEdge(user1, "cursor1"), CreateRelayEdge(user2, "cursor2"), CreateRelayEdge(user3, "cursor3")],
                new PageInfo(true, false, "cursor1", "cursor3"));
            var page = ConnectionArguments.GetFirst(2);

            var result = connection.Truncate(page);

            Assert.IsNotNull(result);
            Assert.IsTrue(result.PageInfo.HasNextPage);
        }

        [TestMethod]
        public void TruncateExistingPageInfoHasPreviousPagePreservesHasPreviousPage()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = new Connection<RelayEdge<User>, User>(
                [CreateRelayEdge(user1, "cursor1"), CreateRelayEdge(user2, "cursor2"), CreateRelayEdge(user3, "cursor3")],
                new PageInfo(false, true, "cursor1", "cursor3"));
            var page = ConnectionArguments.GetFirst(2);

            var result = connection.Truncate(page);

            Assert.IsNotNull(result);
            Assert.IsTrue(result.PageInfo.HasPreviousPage);
        }

        #endregion

        #region GetPagedConnection Tests

        [TestMethod]
        public void GetPagedConnectionNullPageReturnsOriginalConnection()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            var result = connection.GetPagedConnection(null);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreSame(connection, result);
        }

        [TestMethod]
        public void GetPagedConnectionEmptyAfterAndBeforeReturnsOriginalConnection()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));
            var page = ConnectionArguments.GetFirst(10);

            var result = connection.GetPagedConnection(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreSame(connection, result);
        }

        [TestMethod]
        public void GetPagedConnectionWithAfterCursorReturnsEdgesAfterCursor()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(10, "cursor1");

            var result = connection.GetPagedConnection(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
            Assert.AreEqual("cursor3", result.Edges[1].Cursor);
        }

        [TestMethod]
        [ExpectedException(typeof(NotSupportedException))]
        public void GetPagedConnectionWithBeforeCursorThrowsNotSupportedException()
        {
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));
            var page = ConnectionArguments.GetLast(10, "cursor2");

            connection.GetPagedConnection(page);
        }

        [TestMethod]
        public void GetPagedConnectionAfterCursorWithEmptyAfterIncludesAllEdges()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));
            var page = ConnectionArguments.GetFirst(10, string.Empty);

            var result = connection.GetPagedConnection(page);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        public void GetPagedConnectionUpdatesStartAndEndCursors()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(10, "cursor1");

            var result = connection.GetPagedConnection(page);

            Assert.IsNotNull(result);
            Assert.AreEqual("cursor2", result.PageInfo.StartCursor);
            Assert.AreEqual("cursor3", result.PageInfo.EndCursor);
        }

        #endregion

        #region ToConnection Tests

        [TestMethod]
        public void ToConnectionEnumerableOfEdgesCreatesConnection()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edges = new[]
            {
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2")
            };

            var result = edges.ToConnection();

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.PageInfo.StartCursor);
            Assert.AreEqual("cursor2", result.PageInfo.EndCursor);
            Assert.IsFalse(result.PageInfo.HasNextPage);
            Assert.IsFalse(result.PageInfo.HasPreviousPage);
        }

        [TestMethod]
        public void ToConnectionEmptyEnumerableCreatesEmptyConnection()
        {
            var edges = Enumerable.Empty<RelayEdge<User>>();

            var result = edges.ToConnection();

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
            Assert.AreEqual(string.Empty, result.PageInfo.StartCursor);
            Assert.AreEqual(string.Empty, result.PageInfo.EndCursor);
        }

        [TestMethod]
        public void ToConnectionSingleEdgeCreatesConnectionWithSameCursors()
        {
            var user = CreateTestUser("user1");
            var edges = new[] { CreateRelayEdge(user, "cursor1") };

            var result = edges.ToConnection();

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.PageInfo.StartCursor);
            Assert.AreEqual("cursor1", result.PageInfo.EndCursor);
        }

        #endregion

        #region ToImmutableNodeList Tests

        [TestMethod]
        public void ToImmutableNodeListConnectionWithNodesReturnsNodeList()
        {
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            var result = connection.ToImmutableNodeList();

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Count);
            Assert.AreEqual("user1", result[0].Username);
            Assert.AreEqual("user2", result[1].Username);
        }

        [TestMethod]
        public void ToImmutableNodeListEmptyConnectionReturnsEmptyList()
        {
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            var result = connection.ToImmutableNodeList();

            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Count);
        }

        #endregion
    }
}
