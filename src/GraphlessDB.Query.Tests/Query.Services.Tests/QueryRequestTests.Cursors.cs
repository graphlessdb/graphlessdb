/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    public sealed partial class QueryRequestTests
    {
        private const string InvalidCursor = "Invalid cursor for query";

        private static readonly CursorNode s_endOfData = CursorNode.CreateEndOfData();
        private static readonly CursorNode s_nodeA = CursorNode.Empty with { HasType = new HasTypeCursor(NewUser("a").Id, "0", []) };

        // Each query is the only child of the one before it
        private static ImmutableTree<string, GraphQueryNode> Chain(params GraphQuery[] queries)
        {
            var tree = ImmutableTree<string, GraphQueryNode>.Empty.AddNode("0", new GraphQueryNode(queries[0]));
            for (var i = 1; i < queries.Length; i++)
            {
                tree = tree.AddChildNode($"{i - 1}", $"{i}", new GraphQueryNode(queries[i]));
            }

            return tree;
        }

        private static ImmutableTree<string, GraphQueryNode> Zip(ConnectionArguments page, params GraphQuery[] sides)
        {
            var tree = Chain(new ZipNodeConnectionQuery(ImmutableTree<string, GraphQueryNode>.Empty, page, 25, null));
            for (var i = 0; i < sides.Length; i++)
            {
                tree = tree.AddChildNode("0", $"{i + 1}", new GraphQueryNode(sides[i]));
            }

            return tree;
        }

        private static NodeConnectionQuery UsersOf(ConnectionArguments page)
        {
            return new(nameof(User), null, null, page, 25, false, null);
        }

        private static InToEdgeConnectionQuery LikesOf(ConnectionArguments page, IEdgeFilter? filter = null)
        {
            return new(Likes, nameof(User), nameof(User), filter, null, page, 25, false, null);
        }

        private static NodeByIdQuery User(string id)
        {
            return new(NewUser(id).Id, false, null);
        }

        private string ToCursor(CursorNode root, params CursorNode[] children)
        {
            return _cursors.Serialize(children.Aggregate(Cursor.Create(root), (cursor, child) => cursor.AddSubTree(Cursor.Create(child), cursor.GetRootKey())));
        }

        private static CursorNode Index(int index)
        {
            return CursorNode.Empty with { Indexed = new IndexedCursor(index) };
        }

        private async Task<GraphResult> GetAsync(ImmutableTree<string, GraphQueryNode> query, CancellationToken cancellationToken, params string[] expected)
        {
            return await RunAsync(async _ =>
            {
                using var scope = _services.CreateScope();
                return (await scope.GraphDB().QueryExecutionService.GetAsync(query, cancellationToken)).ResultItems.Values.Single();
            }, expected);
        }

        private async Task FailsAsync<TError>(string message, ImmutableTree<string, GraphQueryNode> query, params string[] expected)
            where TError : Exception
        {
            _messages.Messages.Clear();
            await FailAsync<TError>(message, async _ =>
            {
                using var scope = _services.CreateScope();
                await scope.GraphDB().QueryExecutionService.GetAsync(query, Token);
            }, expected);
            Assert.AreEqual("Graph query failed.", string.Join("\n", _messages.Messages));
        }

        private static void AssertPage(string expected, GraphResult result)
        {
            if (result is NodeConnectionResult nodes)
            {
                AssertPage(expected, nodes.Connection);
                return;
            }

            AssertPage(expected, ((EdgeConnectionResult)result).Connection);
        }

        private void AssertResult(string cursor, bool hasMore, GraphResult result)
        {
            Assert.AreEqual((null, cursor, false, hasMore), (result.ChildCursor, Describe(result.Cursor), result.NeedsMoreData, result.HasMoreData));
        }

        [TestMethod]
        public async Task ResultsHaveTheLastCursorAndWhetherThereIsMore()
        {
            var end = _cursors.Serialize(Cursor.Create(s_endOfData));
            foreach (var query in new GraphQuery[] { UsersOf(First(2)), LikesOf(First(2)), new FirstOrDefaultNodeQuery(null), new FirstOrDefaultEdgeQuery(null) })
            {
                using var scope = _services.CreateScope();
                var chain = query is FirstOrDefaultNodeQuery ? Chain(query, UsersOf(First(2)))
                    : query is FirstOrDefaultEdgeQuery ? Chain(query, LikesOf(First(2)), UsersOf(First(2)))
                    : query is NodeConnectionQuery ? Chain(query)
                    : Chain(query, UsersOf(First(2)));
                var none = (await scope.GraphDB().QueryExecutionService.GetAsync(chain, Token)).ResultItems.Values.Single();
                AssertResult("-", false, none);
                Assert.AreEqual(end, none.Cursor);
            }

            await PutFourAsync();
            AssertResult("b", true, await GetAsync(Chain(UsersOf(First(2))), Token, "User first 2"));
            AssertResult("c", true, await GetAsync(Chain(UsersOf(Last(2))), Token, "User last 2"));
            AssertResult("d", false, await GetAsync(Chain(UsersOf(First(4))), Token, "User first 4"));
            AssertResult("a", false, await GetAsync(Chain(new FirstNodeQuery(null), UsersOf(First(2))), Token, "User first 2"));
            AssertResult("a>c(a)", true, await GetAsync(Chain(LikesOf(First(2)), User("a")), Token, "nodes a", "In UserLikesUserEdge of User a first 2", "edges a>b,a>c"));
            AssertResult("a>c(a)", true, await GetAsync(Chain(LikesOf(Last(2)), User("a")), Token, "nodes a", "In UserLikesUserEdge of User a last 2", "edges a>d,a>c"));
            AssertResult("a>b(a)", false, await GetAsync(Chain(new FirstEdgeQuery(null), LikesOf(First(2)), User("a")), Token,
                "nodes a", "In UserLikesUserEdge of User a first 2", "edges a>b,a>c"));
        }

        [TestMethod]
        public async Task FirstAndSingleReadNoMoreThanTheyNeed()
        {
            await PutFourAsync();
            await GetAsync(Chain(new FirstNodeQuery(null), UsersOf(First(1))), Token, "User first 1");
            await FailsAsync<GraphlessDBOperationException>("Result contained more than a single node", Chain(new SingleNodeQuery(null), UsersOf(First(1))),
                "User first 1", "User first 1 after a");
            await FailsAsync<GraphlessDBOperationException>("Result contained more than a single edge", Chain(new SingleEdgeQuery(null), LikesOf(First(1)), User("a")),
                "nodes a", "In UserLikesUserEdge of User a first 1", "edges a>b", "In UserLikesUserEdge of User a first 1 after a>b(a)", "edges a>c");
            var only = (EdgeResult)await GetAsync(Chain(new SingleEdgeQuery(null), LikesOf(First(1)), User("c")), Token,
                "nodes c", "In UserLikesUserEdge of User c first 1", "edges c>d");
            Assert.AreEqual(NewUser("d").Id, only.Edge!.Node.OutId);

            // An edge without a node, and nothing after a cursor
            _change = (request, answer) => request is TryGetNodesRequest ? new TryGetNodesResponse([null]) : answer;
            _messages.Messages.Clear();
            var none = (NodeResult)await GetAsync(Chain(new OutFromEdgeQuery(false, null), new EdgeByIdQuery(Likes, NewUser("a").Id, NewUser("b").Id, false, null)), Token,
                "edges a>b", "nodes b");
            Assert.IsNull(none.Node);
            StringAssert.StartsWith(_messages.Messages.Single(), "Dangling edge detected. Id=", StringComparison.Ordinal);
        }

        [TestMethod]
        public async Task FirstReadsForwardUnlessItIsThePage()
        {
            await PutFourAsync();
            GraphQuery first = new FirstNodeQuery(null);
            AssertResult("d", false, await GetAsync(Chain(first, UsersOf(Last(1))), Token, "User last 1"));

            // Below another connection
            AssertPage("a>d a>c a>b", await GetAsync(Chain(LikesOf(Last(9)), first, UsersOf(First(1))), Token,
                "User first 1", "In UserLikesUserEdge of User a last 9", "edges a>d,a>c,a>b"));

            // Below a node of one edge, which is not a connection
            var node = new OutFromEdgeQuery(false, null);
            AssertResult("a>d(a)", false, await GetAsync(Chain(node, new FirstEdgeQuery(null), LikesOf(Last(1)), User("a")), Token,
                "nodes a", "In UserLikesUserEdge of User a last 1", "edges a>d", "nodes d"));
            AssertPage("c>d", await GetAsync(
                Chain(LikesOf(Last(9)), node, new FirstEdgeQuery(null), LikesOf(First(1)), User("b")), Token,
                "nodes b", "In UserLikesUserEdge of User b first 1", "edges b>c", "nodes c", "In UserLikesUserEdge of User c last 9", "edges c>d"));
        }

        [TestMethod]
        public async Task WhatWasDeletedAtACursorIsLeftOut()
        {
            await PutFourAsync();
            var page = (EdgeConnectionResult)await GetAsync(Chain(LikesOf(First(4)), UsersOf(First(1))), Token,
                "User first 1", "In UserLikesUserEdge of User a first 4", "edges a>b,a>c,a>d",
                "User first 1 after a", "In UserLikesUserEdge of User b first 4", "edges b>c,b>d");
            AssertPage("a>b a>c a>d b>c...", page);

            // The node: its other edges are not read, and nor is the cursor used for another node
            _change = (request, answer) => request is TryGetNodesRequest ? new TryGetNodesResponse([null]) : answer;
            AssertPage("c>d", await GetAsync(Chain(LikesOf(First(4, page.Cursor)), UsersOf(First(1))), Token,
                "nodes b", "User first 1 after b", "In UserLikesUserEdge of User c first 4", "edges c>d",
                "User first 1 after c", "In UserLikesUserEdge of User d first 4"));

            // The edge, when both of its nodes are wanted
            _change = (_, answer) => answer;
            var ends = Chain(new InAndOutFromEdgeConnectionQuery(null, false, null), LikesOf(First(1)), User("a"));
            var one = (NodeConnectionResult)await GetAsync(ends, Token, "nodes a", "In UserLikesUserEdge of User a first 2", "edges a>b,a>c", "nodes a,b,c");
            AssertPage("a...", one);
            var next = Chain(new InAndOutFromEdgeConnectionQuery(null, false, null), LikesOf(First(1, one.Cursor)), User("a"));
            AssertPage("b...", await GetAsync(next, Token, "edges a>b", "nodes b", "nodes a", "In UserLikesUserEdge of User a first 2 after a>b(a)", "edges a>c,a>d", "nodes a,c,d"));
            _change = (request, answer) => request is TryGetEdgesRequest { Keys.Count: 1 } ? new TryGetEdgesResponse([null]) : answer;
            AssertPage("a...", await GetAsync(next, Token, "edges a>b", "nodes a", "In UserLikesUserEdge of User a first 2 after a>b(a)", "edges a>c,a>d", "nodes a,c,d"));
        }

        [TestMethod]
        public async Task ANodeThatMovesIsReadFromTheStart()
        {
            await PutFourAsync();
            var page = await GetAsync(Chain(LikesOf(First(1)), User("a")), Token, "nodes a", "In UserLikesUserEdge of User a first 1", "edges a>b");

            // The node of the cursor is found again after it
            _change = (request, answer) => request is GetConnectionByTypeRequest
                ? new GetConnectionResponse(new RelayEdge<INode>(ToCursor(s_nodeA), NewUser("a")).AsConnection())
                : answer;
            AssertPage("a>c a>d a>b a>c a>d", await GetAsync(Chain(LikesOf(First(9, page.Cursor)), UsersOf(First(1))), Token,
                "nodes a", "In UserLikesUserEdge of User a first 9 after a>b(a)", "edges a>c,a>d",
                "User first 1 after a", "In UserLikesUserEdge of User a first 9", "edges a>b,a>c,a>d"));
        }

        [TestMethod]
        public async Task ThereIsNothingAfterASingleItem()
        {
            await PutFourAsync();
            AssertPage("", await GetAsync(Chain(new WhereNodeConnectionQuery(_ => Task.FromResult(true), First(1, ToCursor(s_endOfData, s_nodeA)), 25, false, null), User("a")), Token));
            AssertPage("a", await GetAsync(Chain(new WhereNodeConnectionQuery(_ => Task.FromResult(true), First(1), 25, false, null), User("a")), Token, "nodes a"));
        }

        [TestMethod]
        public async Task OnlyThePageHasTheCursorAndTheDirection()
        {
            await PutFourAsync();
            var b = ToCursor(s_nodeA with { HasType = new HasTypeCursor(NewUser("b").Id, "0", []) });

            // Another connection can start at a cursor, until the page has one
            var page = await GetAsync(Chain(LikesOf(First(1)), UsersOf(First(1, b))), Token,
                "User first 1 after b", "In UserLikesUserEdge of User c first 1", "edges c>d",
                "User first 1 after c", "In UserLikesUserEdge of User d first 1");
            AssertPage("c>d", page);
            AssertPage("", await GetAsync(Chain(LikesOf(First(1, page.Cursor)), UsersOf(First(1, b))), Token,
                "nodes c", "In UserLikesUserEdge of User c first 1 after c>d(c)", "User first 1 after c", "In UserLikesUserEdge of User d first 1"));

            AssertPage("a>d a>c a>b", await GetAsync(Chain(LikesOf(Last(4)), UsersOf(Last(5, b))), Token,
                "User last 5 before b", "In UserLikesUserEdge of User a last 4", "edges a>d,a>c,a>b"));
            await FailsAsync<NotSupportedException>("Only the outermost connection can be read backward", Chain(LikesOf(First(1)), UsersOf(Last(1))));
            await FailsAsync<NotSupportedException>("Only the outermost connection can have a cursor when reading backward", Chain(LikesOf(Last(1)), UsersOf(First(1, b))));
        }

        [TestMethod]
        public async Task CursorsMustBeForTheQuery()
        {
            await PutFourAsync();
            foreach (var cursor in new[]
            {
                ToCursor(s_nodeA),
                ToCursor(Index(-1), s_nodeA, s_nodeA),
                ToCursor(Index(2), s_nodeA, s_nodeA),
                ToCursor(Index(0)),
                ToCursor(Index(1), s_nodeA),
                ToCursor(Index(0), s_nodeA, s_nodeA, s_nodeA),
            })
            {
                await FailsAsync<GraphlessDBOperationException>(InvalidCursor, Zip(First(1, cursor), User("a"), User("b")));
            }

            foreach (var children in new CursorNode[][] { [], [s_nodeA, s_nodeA] })
            {
                await FailsAsync<GraphlessDBOperationException>(InvalidCursor,
                    Chain(new WhereNodeConnectionQuery(_ => Task.FromResult(true), First(1, ToCursor(s_endOfData, children)), 25, false, null), UsersOf(First(1))));
            }

            await FailsAsync<GraphlessDBOperationException>(InvalidCursor, Chain(LikesOf(First(1, ToCursor(s_nodeA, s_nodeA))), UsersOf(First(1))));
            var edge = CursorNode.Empty with { HasInEdge = new HasInEdgeCursor(NewUser("a").Id, Likes, NewUser("b").Id) };
            await FailsAsync<GraphlessDBOperationException>(InvalidCursor, Chain(LikesOf(First(1, ToCursor(edge, edge))), UsersOf(First(1))));
        }

        [TestMethod]
        public async Task AZipReadsEachSideOnlyWhenItNeedsIt()
        {
            await PutFourAsync();
            AssertPage("a b...", await GetAsync(Zip(First(2), UsersOf(First(1)), User("b")), Token,
                "User first 1", "nodes b", "User first 1 after a", "User first 1 after b"));

            // The other side has not been read, or is left out
            var a = s_nodeA with { HasType = new HasTypeCursor(NewUser("a").Id, "0", []) };
            foreach (var children in new CursorNode[][] { [a], [a, s_endOfData] })
            {
                AssertPage("d...", await GetAsync(Zip(First(1, ToCursor(Index(0), children)), UsersOf(First(4)), User("d")), Token, "User first 4 after a", "nodes d"));
            }

            // Both sides have been read
            AssertPage("b...", await GetAsync(Zip(First(1, ToCursor(Index(1), a, a)), UsersOf(First(4)), User("a")), Token, "User first 4 after a"));

            await FailsAsync<NotSupportedException>("A zip cannot be read backward", Zip(Last(1), User("a"), User("b")));
            await FailsAsync<NotSupportedException>("A zip has two sides", Zip(First(1), User("a")));
            await FailsAsync<NotSupportedException>("A zip has two sides", Zip(First(1), User("a"), User("b"), User("c")));
        }

        [TestMethod]
        public async Task QueriesMustGiveWhatTheirParentNeeds()
        {
            await FailsAsync<NotSupportedException>("Query type 'EdgeByIdQuery' does not give nodes",
                Chain(LikesOf(First(1)), new EdgeByIdQuery(Likes, NewUser("a").Id, NewUser("b").Id, false, null)));
            await FailsAsync<NotSupportedException>("Query type 'NodeByIdQuery' does not give edges", Chain(new InFromEdgeQuery(false, null), User("a")));
            await FailsAsync<NotSupportedException>("Query type 'OtherEdgeQuery' is not supported", Chain(new InFromEdgeConnectionQuery(null, false, null), new OtherEdgeQuery(), User("a")));
        }

        private sealed record OtherEdgeQuery() : ToEdgeConnectionQuery(Likes, null, null, First(1), 25, false, null);

        [TestMethod]
        public async Task NothingMoreIsReadOnceItIsCancelled()
        {
            await PutFourAsync();
            var none = new UserFilter { Username = new StringFilter { Contains = "z" } };
            var noEdge = new UserLikesUserEdgeFilter { LikesUsername = new StringFilter { Contains = "z" } };
            await CancelAsync(Chain(UsersOf(First(1)) with { Filter = none, PreFilteredPageSize = 1 }), "User first 1");
            await CancelAsync(Chain(LikesOf(First(1), noEdge) with { PreFilteredPageSize = 1 }, UsersOf(First(1))), "User first 1");
            await CancelAsync(Zip(First(2), User("a"), User("b")), "nodes a", "nodes b");

            // The edges of a node are cancelled between their pages too
            await CancelAsync(Chain(LikesOf(First(1), noEdge) with { PreFilteredPageSize = 1 }, User("a")), 3,
                "nodes a", "In UserLikesUserEdge of User a first 1", "edges a>b");
            await CancelAsync(Chain(new OutFromEdgeConnectionQuery(null, false, null), LikesOf(First(1)), User("a")), 3,
                "nodes a", "In UserLikesUserEdge of User a first 2", "edges a>b,a>c");
        }

        private Task CancelAsync(ImmutableTree<string, GraphQueryNode> query, params string[] expected)
        {
            return CancelAsync(query, expected.Length, expected);
        }

        // Cancels it when it has made this many requests
        private async Task CancelAsync(ImmutableTree<string, GraphQueryNode> query, int count, params string[] expected)
        {
            using var source = new CancellationTokenSource();
            using var scope = _services.CreateScope();
            _requests.Clear();
            _onAnswer = () =>
            {
                if (_requests.Count == count)
                {
                    source.Cancel();
                }
            };
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => scope.GraphDB().QueryExecutionService.GetAsync(query, source.Token));
            _onAnswer = () => { };
            AssertRequests(expected);
        }
    }
}
