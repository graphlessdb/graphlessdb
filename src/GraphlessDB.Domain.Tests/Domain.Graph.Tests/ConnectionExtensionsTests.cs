/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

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
            // Arrange
            var user = CreateTestUser("testuser");
            var edge = CreateRelayEdge<INode>(user, "cursor1");
            var connection = CreateConnection(edge);

            // Act
            var result = connection.AsType<User>();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual(user.Username, result.Edges[0].Node.Username);
        }

        [TestMethod]
        public void AsTypeEdgeConnectionConvertsToTypedConnection()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge = UserLikesUserEdge.New(user1, user2);
            var relayEdge = CreateRelayEdge<IEdge>(edge, "cursor1");
            var connection = new Connection<RelayEdge<IEdge>, IEdge>(
                [relayEdge],
                new PageInfo(false, false, "cursor1", "cursor1"));

            // Act
            var result = connection.AsType<UserLikesUserEdge>();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual(edge.LikedByUsername, result.Edges[0].Node.LikedByUsername);
        }

        [TestMethod]
        public void AsTypeEmptyConnectionReturnsEmptyTypedConnection()
        {
            // Arrange
            var connection = new Connection<RelayEdge<INode>, INode>(
                [],
                PageInfo.Empty);

            // Act
            var result = connection.AsType<User>();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        #endregion

        #region FromCursorInclusive Tests

        [TestMethod]
        public void FromCursorInclusiveValidCursorReturnsEdgesFromCursor()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            // Act
            var result = connection.FromCursorInclusive("cursor2");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
            Assert.AreEqual("cursor3", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void FromCursorInclusiveFirstCursorReturnsAllEdges()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.FromCursorInclusive("cursor1");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        public void FromCursorInclusiveLastCursorReturnsLastEdge()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.FromCursorInclusive("cursor2");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorInclusiveDuplicateCursorsThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            // Act
            connection.FromCursorInclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorInclusiveCursorNotFoundThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            // Act
            connection.FromCursorInclusive("nonexistent");
        }

        #endregion

        #region FromCursorExclusive Tests

        [TestMethod]
        public void FromCursorExclusiveValidCursorReturnsEdgesAfterCursor()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            // Act
            var result = connection.FromCursorExclusive("cursor1");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
            Assert.AreEqual("cursor3", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void FromCursorExclusiveLastCursorReturnsEmpty()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.FromCursorExclusive("cursor2");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorExclusiveDuplicateCursorsThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            // Act
            connection.FromCursorExclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void FromCursorExclusiveCursorNotFoundThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            // Act
            connection.FromCursorExclusive("nonexistent");
        }

        #endregion

        #region ToCursorInclusive Tests

        [TestMethod]
        public void ToCursorInclusiveValidCursorReturnsEdgesToCursor()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            // Act
            var result = connection.ToCursorInclusive("cursor2");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual("cursor2", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void ToCursorInclusiveFirstCursorReturnsFirstEdge()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.ToCursorInclusive("cursor1");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
        }

        [TestMethod]
        public void ToCursorInclusiveLastCursorReturnsAllEdges()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.ToCursorInclusive("cursor2");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorInclusiveDuplicateCursorsThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            // Act
            connection.ToCursorInclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorInclusiveCursorNotFoundThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            // Act
            connection.ToCursorInclusive("nonexistent");
        }

        #endregion

        #region ToCursorExclusive Tests

        [TestMethod]
        public void ToCursorExclusiveValidCursorReturnsEdgesBeforeCursor()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));

            // Act
            var result = connection.ToCursorExclusive("cursor3");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual("cursor2", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void ToCursorExclusiveFirstCursorReturnsEmpty()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.ToCursorExclusive("cursor1");

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorExclusiveDuplicateCursorsThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edge1 = CreateRelayEdge(user1, "cursor1");
            var edge2 = CreateRelayEdge(user2, "cursor1");
            var connection = new Connection<RelayEdge<User>, User>(
                [edge1, edge2],
                new PageInfo(false, false, "cursor1", "cursor1"));

            // Act
            connection.ToCursorExclusive("cursor1");
        }

        [TestMethod]
        [ExpectedException(typeof(GraphlessDBOperationException))]
        public void ToCursorExclusiveCursorNotFoundThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            // Act
            connection.ToCursorExclusive("nonexistent");
        }

        #endregion

        #region Single Tests

        [TestMethod]
        public void SingleConnectionWithOneEdgeReturnsSingleEdge()
        {
            // Arrange
            var user = CreateTestUser("testuser");
            var connection = CreateConnection(CreateRelayEdge(user, "cursor1"));

            // Act
            var result = connection.Single();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("testuser", result.Edges[0].Node.Username);
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void SingleConnectionWithMultipleEdgesThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            connection.Single();
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void SingleEmptyConnectionThrowsException()
        {
            // Arrange
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            // Act
            connection.Single();
        }

        #endregion

        #region SingleOrDefault Tests

        [TestMethod]
        public void SingleOrDefaultConnectionWithOneEdgeReturnsSingleEdge()
        {
            // Arrange
            var user = CreateTestUser("testuser");
            var connection = CreateConnection(CreateRelayEdge(user, "cursor1"));

            // Act
            var result = connection.SingleOrDefault();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("testuser", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public void SingleOrDefaultEmptyConnectionReturnsEmptyConnection()
        {
            // Arrange
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            // Act
            var result = connection.SingleOrDefault();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void SingleOrDefaultConnectionWithMultipleEdgesThrowsException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            connection.SingleOrDefault();
        }

        #endregion

        #region Select Tests

        [TestMethod]
        public void SelectWithSelectorTransformsNodes()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.Select(edge => new RelayEdge<Car>(edge.Cursor, CreateTestCar(edge.Node.Username)));

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Model);
            Assert.AreEqual("user2", result.Edges[1].Node.Model);
        }

        [TestMethod]
        public void SelectWithIndexSelectorTransformsNodesWithIndex()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.Select((edge, index) =>
                new RelayEdge<Car>(edge.Cursor, CreateTestCar($"{edge.Node.Username}_{index}")));

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("user1_0", result.Edges[0].Node.Model);
            Assert.AreEqual("user2_1", result.Edges[1].Node.Model);
        }

        [TestMethod]
        public void SelectEmptyConnectionReturnsEmptyConnection()
        {
            // Arrange
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            // Act
            var result = connection.Select(edge => new RelayEdge<Car>(edge.Cursor, CreateTestCar("test")));

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        #endregion

        #region First Tests

        [TestMethod]
        public void FirstConnectionWithEdgesReturnsFirstEdge()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.First();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        [ExpectedException(typeof(InvalidOperationException))]
        public void FirstEmptyConnectionThrowsException()
        {
            // Arrange
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            // Act
            connection.First();
        }

        #endregion

        #region FirstOrDefault Tests

        [TestMethod]
        public void FirstOrDefaultConnectionWithEdgesReturnsFirstEdge()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.FirstOrDefault();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public void FirstOrDefaultEmptyConnectionReturnsEmptyConnection()
        {
            // Arrange
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            // Act
            var result = connection.FirstOrDefault();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
        }

        #endregion

        #region Truncate Tests

        [TestMethod]
        public void TruncateEdgeCountLessThanPageSizeReturnsOriginalConnection()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));
            var page = ConnectionArguments.GetFirst(10);

            // Act
            var result = connection.Truncate(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.IsFalse(result.PageInfo.HasNextPage);
        }

        [TestMethod]
        public void TruncateEdgeCountExceedsPageSizeReturnsTruncatedConnection()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(2);

            // Act
            var result = connection.Truncate(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor1", result.Edges[0].Cursor);
            Assert.AreEqual("cursor2", result.Edges[1].Cursor);
        }

        [TestMethod]
        public void TruncateWithAfterCursorSetsHasNextPageTrue()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(2, "cursor0");

            // Act
            var result = connection.Truncate(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.IsTrue(result.PageInfo.HasNextPage);
        }

        [TestMethod]
        public void TruncateWithBeforeCursorSetsHasPreviousPageTrue()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetLast(2, "cursor5");

            // Act
            var result = connection.Truncate(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.IsTrue(result.PageInfo.HasPreviousPage);
        }

        [TestMethod]
        public void TruncateExistingPageInfoHasNextPagePreservesHasNextPage()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = new Connection<RelayEdge<User>, User>(
                [CreateRelayEdge(user1, "cursor1"), CreateRelayEdge(user2, "cursor2"), CreateRelayEdge(user3, "cursor3")],
                new PageInfo(true, false, "cursor1", "cursor3"));
            var page = ConnectionArguments.GetFirst(2);

            // Act
            var result = connection.Truncate(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.IsTrue(result.PageInfo.HasNextPage);
        }

        [TestMethod]
        public void TruncateExistingPageInfoHasPreviousPagePreservesHasPreviousPage()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = new Connection<RelayEdge<User>, User>(
                [CreateRelayEdge(user1, "cursor1"), CreateRelayEdge(user2, "cursor2"), CreateRelayEdge(user3, "cursor3")],
                new PageInfo(false, true, "cursor1", "cursor3"));
            var page = ConnectionArguments.GetFirst(2);

            // Act
            var result = connection.Truncate(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.IsTrue(result.PageInfo.HasPreviousPage);
        }

        #endregion

        #region GetPagedConnection Tests

        [TestMethod]
        public void GetPagedConnectionNullPageReturnsOriginalConnection()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));

            // Act
            var result = connection.GetPagedConnection(null);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreSame(connection, result);
        }

        [TestMethod]
        public void GetPagedConnectionEmptyAfterAndBeforeReturnsOriginalConnection()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));
            var page = ConnectionArguments.GetFirst(10);

            // Act
            var result = connection.GetPagedConnection(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreSame(connection, result);
        }

        [TestMethod]
        public void GetPagedConnectionWithAfterCursorReturnsEdgesAfterCursor()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(10, "cursor1");

            // Act
            var result = connection.GetPagedConnection(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
            Assert.AreEqual("cursor2", result.Edges[0].Cursor);
            Assert.AreEqual("cursor3", result.Edges[1].Cursor);
        }

        [TestMethod]
        [ExpectedException(typeof(NotSupportedException))]
        public void GetPagedConnectionWithBeforeCursorThrowsNotSupportedException()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var connection = CreateConnection(CreateRelayEdge(user1, "cursor1"));
            var page = ConnectionArguments.GetLast(10, "cursor2");

            // Act
            connection.GetPagedConnection(page);
        }

        [TestMethod]
        public void GetPagedConnectionAfterCursorWithEmptyAfterIncludesAllEdges()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));
            var page = ConnectionArguments.GetFirst(10, string.Empty);

            // Act
            var result = connection.GetPagedConnection(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        public void GetPagedConnectionUpdatesStartAndEndCursors()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var user3 = CreateTestUser("user3");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"),
                CreateRelayEdge(user3, "cursor3"));
            var page = ConnectionArguments.GetFirst(10, "cursor1");

            // Act
            var result = connection.GetPagedConnection(page);

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual("cursor2", result.PageInfo.StartCursor);
            Assert.AreEqual("cursor3", result.PageInfo.EndCursor);
        }

        #endregion

        #region ToConnection Tests

        [TestMethod]
        public void ToConnectionEnumerableOfEdgesCreatesConnection()
        {
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var edges = new[]
            {
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2")
            };

            // Act
            var result = edges.ToConnection();

            // Assert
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
            // Arrange
            var edges = Enumerable.Empty<RelayEdge<User>>();

            // Act
            var result = edges.ToConnection();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Edges.Count);
            Assert.AreEqual(string.Empty, result.PageInfo.StartCursor);
            Assert.AreEqual(string.Empty, result.PageInfo.EndCursor);
        }

        [TestMethod]
        public void ToConnectionSingleEdgeCreatesConnectionWithSameCursors()
        {
            // Arrange
            var user = CreateTestUser("user1");
            var edges = new[] { CreateRelayEdge(user, "cursor1") };

            // Act
            var result = edges.ToConnection();

            // Assert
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
            // Arrange
            var user1 = CreateTestUser("user1");
            var user2 = CreateTestUser("user2");
            var connection = CreateConnection(
                CreateRelayEdge(user1, "cursor1"),
                CreateRelayEdge(user2, "cursor2"));

            // Act
            var result = connection.ToImmutableNodeList();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Count);
            Assert.AreEqual("user1", result[0].Username);
            Assert.AreEqual("user2", result[1].Username);
        }

        [TestMethod]
        public void ToImmutableNodeListEmptyConnectionReturnsEmptyList()
        {
            // Arrange
            var connection = new Connection<RelayEdge<User>, User>(
                [],
                PageInfo.Empty);

            // Act
            var result = connection.ToImmutableNodeList();

            // Assert
            Assert.IsNotNull(result);
            Assert.AreEqual(0, result.Count);
        }

        #endregion
    }
}
