/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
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
        private static CancellationToken Token => CancellationToken.None;

        [TestMethod]
        public async Task HouseKeepingIsRunByTheStore()
        {
            using var source = new CancellationTokenSource();
            await RunAsync(async _ =>
            {
                using var scope = _services.CreateScope();
                await scope.GraphDB().HouseKeepingService.RunHouseKeepingAsync(source.Token);
                return true;
            }, "housekeeping that can be cancelled");
        }

        [TestMethod]
        public async Task PagesOfNodesAskOnlyForWhatTheyNeed()
        {
            await PutFourAsync();
            var page = await RunAsync(g => g.Nodes<User>().GetAsync(With(First(2)), Token), "User first 2");
            AssertPage("a b...", page);
            AssertPage("c d", await RunAsync(g => g.Nodes<User>().GetAsync(With(First(2, page.PageInfo.EndCursor)), Token), "User first 2 after b"));
            // A page that is read backward starts with the last item
            AssertPage("...d c", await RunAsync(g => g.Nodes<User>().GetAsync(With(Last(2)), Token), "User last 2"));
            AssertPage("a", await RunAsync(g => g.Nodes<User>().GetAsync(With(Last(2, page.PageInfo.EndCursor)), Token), "User last 2 before b"));

            // A filter that is applied afterwards reads as many at a time as it is told, until the page is full and it has seen one more
            var filter = new UserFilter { Username = new StringFilter { Ne = "a" } };
            AssertPage("b c...", await RunAsync(g => g.Nodes<User>(o => o with { Filter = filter }).GetAsync(With(First(2), 9, 1), Token),
                "User first 1",
                "User first 1 after a",
                "User first 1 after b",
                "User first 1 after c"));
            AssertPage("b c d", await RunAsync(g => g.Nodes<User>(o => o with { Filter = filter }).GetAsync(With(First(3), 9, 3), Token),
                "User first 3",
                "User first 3 after c"));
        }

        [TestMethod]
        public async Task APageOfNothingSaysWhetherThereIsAnything()
        {
            AssertPage("", await RunAsync(g => g.Nodes<User>().GetAsync(With(First(0)), Token), "User first 1"));
            await PutAsync(NewUser("a"));
            AssertPage("...", await RunAsync(g => g.Nodes<User>().GetAsync(With(First(0)), Token), "User first 1"));
        }

        [TestMethod]
        public async Task PagesOfEdgesAskOnlyForWhatTheyNeed()
        {
            await PutFourAsync();
            var page = await RunAsync(g => g.Nodes<User>().InToEdges<UserLikesUserEdge, User>().GetAsync(With(First(4), 2), Token),
                "User first 2",
                "In UserLikesUserEdge of User a,b first 4",
                "edges a>b,a>c,a>d,b>c");
            AssertPage("a>b a>c a>d b>c...", page);
            AssertPage("b>d c>d", await RunAsync(g => g.Nodes<User>().InToEdges<UserLikesUserEdge, User>().GetAsync(With(First(4, page.PageInfo.EndCursor), 2), Token),
                "nodes b",
                "In UserLikesUserEdge of User b first 4 after b>c(b)",
                "edges b>d",
                "User first 2 after b",
                "In UserLikesUserEdge of User c,d first 4",
                "edges c>d"));

            // Nothing has to be read for edges that are not there
            AssertPage("", await RunAsync(g => g.Node<User>(NewUser("d").Id).InToEdges<UserLikesUserEdge, User>().GetAsync(With(First(4)), Token),
                "nodes d",
                "In UserLikesUserEdge of User d first 4"));

            var filter = new UserLikesUserEdgeFilter { LikesUsername = new StringFilter { Ne = "b" } };
            AssertPage("a>c...", await RunAsync(g => g.Node<User>(NewUser("a").Id).InToEdges<UserLikesUserEdge, User>(o => o with { Filter = filter }).GetAsync(With(First(1), 9, 2), Token),
                "nodes a",
                "In UserLikesUserEdge of User a first 2",
                "edges a>b,a>c",
                "In UserLikesUserEdge of User a first 2 after a>c(a)",
                "edges a>d"));
        }

        [TestMethod]
        public async Task EveryKindOfEdgeQueryAsksForItsOwnEdges()
        {
            await PutFourAsync();
            var (b, page) = (NewUser("b").Id, With(First(9)));
            await RunAsync(g => g.Node<User>(b).InToEdges<UserLikesUserEdge, User>().GetAsync(page, Token), "nodes b", "In UserLikesUserEdge of User b first 9", "edges b>c,b>d");
            await RunAsync(g => g.Node<User>(b).InToEdges().GetAsync(page, Token), "nodes b", "In any of User b first 9", "edges b>c,b>d");
            await RunAsync(g => g.Node<User>(b).OutToEdges<UserLikesUserEdge, User>().GetAsync(page, Token), "nodes b", "Out UserLikesUserEdge of User b first 9", "edges a>b");
            await RunAsync(g => g.Node<User>(b).OutToEdges().GetAsync(page, Token), "nodes b", "Out any of User b first 9", "edges a>b");
            await RunAsync(g => g.Node<User>(b).InAndOutToEdges<UserLikesUserEdge>().GetAsync(page, Token), "nodes b", "InAndOut UserLikesUserEdge of User b first 9", "edges a>b,b>c,b>d");
        }

        [TestMethod]
        public async Task NodesOfEdgesReadOneMoreEdgeThanThePage()
        {
            await PutFourAsync();
            var page = await RunAsync(g => g.Nodes<User>().InToEdges<UserLikesUserEdge, User>().OutFromEdges().GetAsync(With(First(2), 1), Token),
                "User first 1",
                "In UserLikesUserEdge of User a first 3",
                "edges a>b,a>c,a>d",
                "nodes b,c,d");
            AssertPage("b c...", page);

            // Both ends of an edge are read, and only the first time that each is found
            AssertPage("a b...", await RunAsync(g => g.Node<User>(NewUser("a").Id).InToEdges<UserLikesUserEdge, User>().InAndOutFromEdges().GetAsync(With(First(2)), Token),
                "nodes a",
                "In UserLikesUserEdge of User a first 3",
                "edges a>b,a>c,a>d",
                "nodes a,b,c,d"));

            // An edge has all of the options that its query was given
            await RunAsync(async g =>
            {
                var query = g.Nodes<User>().InToEdges<UserLikesUserEdge, User>().Query;
                using var scope = _services.CreateScope();
                var result = (EdgeConnectionResult)(await scope.GraphDB().QueryExecutionService.GetAsync(With(First(2), 1)(query), Token)).ResultItems.Values.Single();
                Assert.AreEqual((null, result.Connection.PageInfo.EndCursor, false, true), (result.ChildCursor, result.Cursor, result.NeedsMoreData, result.HasMoreData));
                return true;
            }, "User first 1", "In UserLikesUserEdge of User a first 2", "edges a>b,a>c");
        }
    }
}
