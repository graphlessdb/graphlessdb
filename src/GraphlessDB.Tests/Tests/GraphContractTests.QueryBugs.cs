/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Query;
using GraphlessDB.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    /// <summary>
    /// One test for each bug found in queries. See src/Verification/BUGS.md.
    /// </summary>
    public abstract partial class GraphContractTests
    {
        private static readonly UserOrder s_byUsername = new() { Username = OrderDirection.Asc };
        private static readonly UserLikesUserEdgeOrder s_byLikes = new() { LikesUsername = OrderDirection.Asc };

        [TestMethod]
        public async Task Bug90EdgesAreFilteredByEveryKindOfFilter()
        {
            var services = await CreateLikesAsync("a>b a>ab a>c");
            Assert.AreEqual("a>ab,a>b", await ReadEdgesAsync(services, 5, g => FirstUser(g)
                .InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes, Filter = new UserLikesUserEdgeFilter { LikesUsername = new StringFilter { Contains = "b" } } })));
            Assert.AreEqual("", await ReadEdgesAsync(services, 5, g => FirstUser(g)
                .InToEdges<UserLikesUserEdge, User>(c => c with { Filter = new UserLikesUserEdgeFilter { LikedByUsername = new StringFilter { Eq = "c" } } })));
        }

        [TestMethod]
        public async Task Bug91LessThanMeansLessThan()
        {
            var services = await CreateLikesAsync("a b c");
            Assert.AreEqual("a", await ReadUsersAsync(services, 5, g => g.Users(s_byUsername, new UserFilter { Username = new StringFilter { Lt = "b" } })));
        }

        [TestMethod]
        public async Task Bug92TextIsComparedInTheOrderOfTheStore()
        {
            // The first is U+FFEE and the second U+1F600, which .NET sorts the other way round
            var services = await CreateLikesAsync("\uffee \U0001F600");
            Assert.AreEqual("\uffee,\U0001F600", await ReadUsersAsync(services, 5, g => g.Users(s_byUsername)));
            Assert.AreEqual("\U0001F600", await ReadUsersAsync(services, 5, g => g.Users(s_byUsername, new UserFilter { Username = new StringFilter { Gt = "\uffee" } })));
        }

        [TestMethod]
        [DataRow(1)]
        [DataRow(5)]
        public async Task Bug93WhereFinishes(int size)
        {
            var services = await CreateLikesAsync("a ab b ba c a>b a>c");
            FluentNodeConnectionQuery<TestGraph, User> Containing(FluentGraphQuery<TestGraph> g, char text)
            {
                return g
                .Users(s_byUsername)
                .Where(c => c.Item.Node.Username.Contains(text, StringComparison.Ordinal));
            }

            Task<User?> SingleAsync(char text)
            {
                return RunQueryAsync(
                            services, g => Containing(g, text).SingleOrDefault().GetAsync(true, size, size, Timeout()));
            }

            Assert.AreEqual("c", (await SingleAsync('c'))?.Username);
            Assert.IsNull(await SingleAsync('z'));
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => SingleAsync('b'));

            foreach (var pageSize in new[] { 1, 2, 5 })
            {
                Assert.AreEqual("ab,ba", await ReadUsersAsync(
                    services, pageSize, g => Containing(g, 'b').Where(c => c.Item.Node.Username.Contains('a', StringComparison.Ordinal)), size));
            }
        }

        [TestMethod]
        public async Task Bug93WhereOnlyHasANextPageIfItHasItems()
        {
            var services = await CreateLikesAsync("a b c");
            var page = await RunQueryAsync(services, g => g
                .Users(s_byUsername)
                .Where(c => c.Item.Node.Username == "a")
                .GetAsync(true, ConnectionArguments.GetFirst(1), 1, 1, Timeout()));
            Assert.AreEqual("a", page.Edges.Single().Node.Username);
            Assert.IsFalse(page.PageInfo.HasNextPage);
        }

        [TestMethod]
        public async Task Bug94WhereIsToldToReadConsistently()
        {
            var services = await CreateLikesAsync("a");
            var isConsistent = false;
            await ReadUsersAsync(services, 5, g => g.Users().Where(c =>
            {
                isConsistent = c.UseConsistentRead;
                return true;
            }));
            Assert.IsTrue(isConsistent);
        }

        [TestMethod]
        [DataRow("a>b", 1)]
        [DataRow("a>b a>c", 1)]
        [DataRow("a>c", 0)]
        [DataRow("a>c a>b a>ab", 2)]
        public async Task Bug95SingleCountsTheItemsThatMatch(string graph, int count)
        {
            var services = await CreateLikesAsync(graph);
            var filter = new UserLikesUserEdgeFilter { LikesUsername = new StringFilter { Contains = "b" } };
            Task<UserLikesUserEdge?> GetAsync()
            {
                return RunQueryAsync(services, g => FirstUser(g)
                .InToEdges<UserLikesUserEdge, User>(c => c with { Filter = filter })
                .SingleOrDefault()
                .GetAsync(c => c.WithConsistentRead(true).WithPreFilteredConnectionSize(1), Timeout()));
            }

            if (count > 1)
            {
                await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(GetAsync);
                return;
            }

            Assert.AreEqual(count == 0 ? null : "b", (await GetAsync())?.LikesUsername);
        }

        [TestMethod]
        public async Task Bug96NodesOfFilteredNodesEdgesArePaged()
        {
            var services = await CreateLikesAsync("a>c b>a b>c c>a c>b");
            static FluentEdgeConnectionQuery<TestGraph, UserLikesUserEdge, User, User> Edges(FluentGraphQuery<TestGraph> g)
            {
                return g
                .Users(s_byUsername, new UserFilter { Username = new StringFilter { Ne = "b" } })
                .InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes });
            }

            Assert.AreEqual("a>c,c>a,c>b", await ReadEdgesAsync(services, 1, Edges));
            Assert.AreEqual("a>c,c>a,c>b", await ReadEdgesAsync(services, 2, Edges));
            Assert.AreEqual("c,a,b", await ReadUsersAsync(services, 1, g => Edges(g).OutFromEdges()));
        }

        [TestMethod]
        public async Task Bug97BothEndsOfAnEdgeCanBeOnDifferentPages()
        {
            var services = await CreateLikesAsync("a>b a>c");
            static FluentNodeConnectionQuery<TestGraph, User> Nodes(FluentGraphQuery<TestGraph> g)
            {
                return FirstUser(g)
                .InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes })
                .InAndOutFromEdges();
            }

            Assert.AreEqual("a,b,c", await ReadUsersAsync(services, 5, Nodes));

            // Each page only knows of the nodes on it, so the node that has both edges comes again
            Assert.AreEqual("a,b,a,c", await ReadUsersAsync(services, 1, Nodes));
        }

        [TestMethod]
        public async Task Bug97OldCursorsAreForBothEnds()
        {
            var services = await CreateLikesAsync("a>b a>c");
            var page = await RunQueryAsync(services, g => FirstUser(g)
                .InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes })
                .GetAsync(c => c.WithConnectionArguments(ConnectionArguments.GetFirst(1)).WithConsistentRead(true), Timeout()));

            // They were the cursor of the edge, once the nodes at both of its ends had been returned
            var next = await RunQueryAsync(services, g => FirstUser(g)
                .InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes })
                .InAndOutFromEdges()
                .GetAsync(true, ConnectionArguments.GetFirst(5, page.PageInfo.EndCursor), 5, 5, Timeout()));
            Assert.AreEqual("a,c", string.Join(",", next.Edges.Select(e => e.Node.Username)));
        }

        [TestMethod]
        public async Task Bug98FirstIsTheLastWhenReadBackward()
        {
            var services = await CreateLikesAsync("a b c");
            var last = await RunQueryAsync(services, g => g
                .Users(s_byUsername)
                .First()
                .GetAsync(c => c.WithConnectionArguments(ConnectionArguments.GetLast(1)).WithConsistentRead(true), Timeout()));
            Assert.AreEqual("c", last.Username);
        }

        [TestMethod]
        public async Task Bug98PagesCanBeReadBackward()
        {
            var services = await CreateLikesAsync("a b c");
            var last = await RunQueryAsync(services, g => g.Users(s_byUsername).GetAsync(true, ConnectionArguments.GetLast(2), 5, 5, Timeout()));
            Assert.AreEqual("c,b", string.Join(",", last.Edges.Select(e => e.Node.Username)));
            Assert.IsTrue(last.PageInfo.HasPreviousPage);
            var first = await RunQueryAsync(services, g => g.Users(s_byUsername).GetAsync(true, ConnectionArguments.GetLast(2, last.PageInfo.EndCursor), 5, 5, Timeout()));
            Assert.AreEqual("a", string.Join(",", first.Edges.Select(e => e.Node.Username)));
            Assert.IsFalse(first.PageInfo.HasPreviousPage);
        }

        [TestMethod]
        public async Task Bug99ZipCanHaveAnEmptySide()
        {
            var services = await CreateLikesAsync("a b c");
            static FluentNodeConnectionQuery<TestGraph, User> None(FluentGraphQuery<TestGraph> g)
            {
                return g.Users(s_byUsername, new UserFilter { Username = new StringFilter { BeginsWith = "z" } });
            }

            foreach (var size in new[] { 1, 2, 5 })
            {
                Assert.AreEqual("a,b,c", await ReadUsersAsync(services, size, g => g.Users(s_byUsername).Zip(None(g))));
                Assert.AreEqual("a,b,c", await ReadUsersAsync(services, size, g => None(g).Zip(g.Users(s_byUsername))));
            }
        }

        [TestMethod]
        public async Task Bug100ThereIsOnlyANextPageIfItHasItems()
        {
            var services = await CreateLikesAsync("a b c a>b c>b");
            foreach (var preFilteredSize in new[] { 1, 2, 3 })
            {
                var users = await RunQueryAsync(services, g => g
                    .Users(s_byUsername, new UserFilter { Username = new StringFilter { Ne = "c" } })
                    .GetAsync(true, ConnectionArguments.GetFirst(2), 1, preFilteredSize, Timeout()));
                Assert.AreEqual(2, users.Edges.Count);
                Assert.IsFalse(users.PageInfo.HasNextPage, $"Read {preFilteredSize} at once");
            }

            // Both edges are to the same node, so there is nothing else
            var liked = await RunQueryAsync(services, g => g
                .Users(s_byUsername)
                .InToEdges<UserLikesUserEdge, User>()
                .OutFromEdges()
                .GetAsync(true, ConnectionArguments.GetFirst(1), 1, 1, Timeout()));
            Assert.AreEqual("b", liked.Edges.Single().Node.Username);
            Assert.IsFalse(liked.PageInfo.HasNextPage);
        }

        [TestMethod]
        public async Task Bug101MissingEdgeIsReported()
        {
            var services = await CreateLikesAsync("a b");
            var (a, b) = (GlobalId.Get<User>("a"), GlobalId.Get<User>("b"));
            await Assert.ThrowsExceptionAsync<EdgesNotFoundException>(() => RunQueryAsync(services, g => g.Edge<UserLikesUserEdge, User, User>(a, b).GetAsync(true, Timeout())));
        }

        [TestMethod]
        public async Task Bug102DeletedEdgeIsLeftOut()
        {
            // As when an edge is deleted after its row was read from an index
            var services = await CreateLikesAsync("a>b a>c");
            var (a, b) = (GlobalId.Get<User>("a"), GlobalId.Get<User>("b"));
            await DeleteRowAsync(services, a, $"{_graphName}#{HasInEdge.Name}#{nameof(User)}#{nameof(UserLikesUserEdge)}#{a}#{b}");
            Assert.AreEqual("a>c", await ReadEdgesAsync(services, 5, g => FirstUser(g).InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes })));
        }

        [TestMethod]
        [DataRow(5, true)]
        [DataRow(26, true)]
        [DataRow(26, false)]
        public async Task Bug103FilterLooksAtAllOfTheNodesEdges(int count, bool isMatch)
        {
            var services = CreateServices();
            var a = NewUser("a", "a");
            var others = Enumerable.Range(10, count).Select(i => NewUser(!isMatch && i == 9 + count ? "c" : "b", $"x{i}")).ToImmutableList();
            await PutAsync(services, [a, .. others]);
            await PutWithoutChecksAsync(services, [.. others.Select(o => UserLikesUserEdge.New(a, o))]);
            var filter = new UserWithEdgesFilter { Likes = new EdgeEndFilter(new UserFilter { Username = new StringFilter { Eq = "b" } }) };
            Assert.AreEqual(isMatch ? "a" : "", await ReadUsersAsync(services, 5, g => g.Nodes<User>(c => c with { Filter = filter })));
        }

        [TestMethod]
        public async Task Bug104FilterIgnoresEdgesToDeletedNodes()
        {
            var services = await CreateLikesAsync("a>b a>c");
            var c = GlobalId.Get<User>("c");
            await DeleteRowAsync(services, c, $"{_graphName}#type#User#{c}");
            var b = new UserFilter { Username = new StringFilter { Eq = "b" } };
            Assert.AreEqual("a", await ReadUsersAsync(services, 5, g => g.Nodes<User>(o => o with { Filter = new UserWithEdgesFilter { Likes = new EdgeEndFilter(b) } })));
            Assert.AreEqual("a>b", await ReadEdgesAsync(services, 5, g => FirstUser(g).InToEdges<UserLikesUserEdge, User>(o => o with { Filter = new EdgeEndFilter(new UserFilter { Username = new StringFilter { Ne = "z" } }) })));
        }

        [TestMethod]
        public async Task Bug105FilterThatIsNotSupportedIsRefused()
        {
            var services = await CreateLikesAsync("a>b");
            var filter = new UserWithEdgesFilter { Likes = new UserLikesUserEdgeFilter { LikesUsername = new StringFilter { Eq = "c" } } };
            await Assert.ThrowsExceptionAsync<NotSupportedException>(() => ReadUsersAsync(services, 5, g => g.Nodes<User>(o => o with { Filter = filter })));
        }

        [TestMethod]
        public async Task Bug106EdgesCannotBeOrderedByAPropertyThatIsNotQueryable()
        {
            _notQueryable.Add(nameof(UserLikesUserEdge.LikesUsername));
            var services = await CreateLikesAsync("a>b");
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() =>
                ReadEdgesAsync(services, 5, g => FirstUser(g).InToEdges<UserLikesUserEdge, User>(c => c with { Order = s_byLikes })));
        }

        [TestMethod]
        public async Task Bug107PageSizeIsUsedAfterFirstOrDefault()
        {
            var services = await CreateLikesAsync("a>b a>c");
            await RunQueryAsync(services, g =>
            {
                var query = g.Users().FirstOrDefault().InToEdges<UserLikesUserEdge, User>(c => c with { PageSize = 3 });
                Assert.AreEqual(3, ((InToEdgeConnectionQuery)query.Query.GetRootNode().Query).PreFilteredPageSize);
                return Task.FromResult(0);
            });
        }

        [TestMethod]
        public void Bug108GeneratedFilterNamesTheTypeOfTheEdge()
        {
            Assert.AreEqual(nameof(UserLikesUserEdge), new UserLikesUserEdgeFilter().GetEdgeFilter()?.EdgeTypeName);
        }

        // "a b>c" is node a, and nodes b and c with an edge from b to c. Each id is the name.
        private async Task<ServiceProvider> CreateLikesAsync(string graph)
        {
            var parts = graph.Split(' ');
            var users = parts.SelectMany(p => p.Split('>')).Distinct().ToImmutableDictionary(n => n, n => NewUser(n, n));
            var services = CreateServices();
            await PutAsync(services, [.. users.Values]);
            var edges = parts.Select(p => p.Split('>')).Where(p => p.Length == 2).Select(p => UserLikesUserEdge.New(users[p[0]], users[p[1]])).ToImmutableList();
            if (!edges.IsEmpty)
            {
                await PutWithoutChecksAsync(services, [.. edges]);
            }

            return services;
        }

        [TestMethod]
        public async Task Bug110QueriesWithTheSameStartCanBeZipped()
        {
            var services = await CreateLikesAsync("a>b a>c d>a");
            Assert.AreEqual("a,b,c,d", await ReadUsersAsync(services, 5, g =>
            {
                var users = g.Nodes<User>(c => c with { Order = s_byUsername });
                return users.Zip(users);
            }));
            // The two take turns
            Assert.AreEqual("b,d,c", await ReadUsersAsync(services, 5, g =>
            {
                var user = FirstUser(g);
                return user.InToEdges<UserLikesUserEdge, User>().OutFromEdges().Zip(user.OutToEdges<UserLikesUserEdge, User>().InFromEdges());
            }));
        }

        private static FluentNodeQuery<TestGraph, User> FirstUser(FluentGraphQuery<TestGraph> graph)
        {
            return graph.User(GlobalId.Get<User>("a"));
        }

        private static CancellationToken Timeout()
        {
            return new CancellationTokenSource(TimeSpan.FromSeconds(5)).Token;
        }

        private static async Task<T> RunQueryAsync<T>(ServiceProvider services, Func<FluentGraphQuery<TestGraph>, Task<T>> run)
        {
            using var scope = services.CreateScope();
            return await run(scope.GraphDB().Graph<TestGraph>());
        }

        private static async Task<string> ReadUsersAsync(ServiceProvider services, int size, Func<FluentGraphQuery<TestGraph>, FluentNodeConnectionQuery<TestGraph, User>> query, int? innerSize = null)
        {
            return await ReadPagesAsync(async page => ToPage(
                await RunQueryAsync(services, g => query(g).GetAsync(true, page, innerSize ?? size, innerSize ?? size, Timeout())), u => u.Username), size);
        }

        private static async Task<string> ReadEdgesAsync(ServiceProvider services, int size, Func<FluentGraphQuery<TestGraph>, FluentEdgeConnectionQuery<TestGraph, UserLikesUserEdge, User, User>> query, int? innerSize = null)
        {
            return await ReadPagesAsync(async page => ToPage(
                await RunQueryAsync(services, g => query(g).GetAsync(
                    c => c.WithConnectionArguments(page).WithConsistentRead(true).WithIntermediateConnectionSize(innerSize ?? size).WithPreFilteredConnectionSize(innerSize ?? size), Timeout())), e => $"{e.LikedByUsername}>{e.LikesUsername}"), size);
        }

        private static async Task<string> ReadPagesAsync(Func<ConnectionArguments, Task<(PageInfo Info, ImmutableList<string> Items)>> readAsync, int size)
        {
            var items = new List<string>();
            var page = ConnectionArguments.GetFirst(size);
            for (var i = 0; i < 100; i++)
            {
                var (info, found) = await readAsync(page);
                items.AddRange(found);
                if (!info.HasNextPage)
                {
                    return string.Join(",", items);
                }

                page = ConnectionArguments.GetFirst(size, info.EndCursor);
            }

            throw new AssertFailedException($"The pages never end: {string.Join(",", items)}");
        }

        private async Task DeleteRowAsync(ServiceProvider services, string subject, string predicate)
        {
            await RunStoreAsync(services, s => s.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest(
                    Guid.NewGuid().ToString(),
                    false,
                    [WriteRDFTriple.Create(new DeleteRDFTriple(TableName, new RDFTripleKey(subject, predicate), VersionDetailCondition.None))]),
                Token));
        }

        private sealed class UserWithEdgesFilter : INodeFilter
        {
            public DateTimeFilter? CreatedAt { get; set; }

            public IEdgeFilter? Likes { get; set; }
        }

        // The node that is liked
        private sealed class EdgeEndFilter(INodeFilter filter) : IEdgeFilter
        {
            public EdgeFilter? GetEdgeFilter()
            {
                return new EdgeFilter(nameof(UserLikesUserEdge), nameof(User), nameof(User), null, filter, []);
            }
        }
    }
}
