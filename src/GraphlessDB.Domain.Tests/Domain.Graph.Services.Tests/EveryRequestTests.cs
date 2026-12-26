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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Domain.Graph.Services.Tests
{
    /// <summary>
    /// Exactly which requests each call makes to the store, and what it does with unusual responses and arguments.
    /// src/Verification/tla/GraphCalls.tla specifies the order of the requests.
    /// </summary>
    [TestClass]
    public sealed class EveryRequestTests : IDisposable
    {
        private const string Likes = nameof(UserLikesUserEdge);
        private const string LikedBy = nameof(UserLikesUserEdge.LikedByUsername);
        private const string Username = nameof(User.Username);

        private readonly LoggingStore _store = new();
        private readonly MessageLog _log = new();
        private readonly ServiceProvider _services;
        private int _partitionCount = 1;

        public EveryRequestTests()
        {
            var services = new ServiceCollection();
            services
                .AddGraphlessDBGraphOptions(o =>
                {
                    o.TableName = "T";
                    o.GraphName = "app";
                })
                .AddGraphEntityTypeNativeServiceOptions(o =>
                {
                    foreach (var type in new[] { typeof(Car), typeof(User), typeof(UserLikesUserEdge), typeof(UserOwnsCarEdge) })
                    {
                        o.TypeMappings.Add(type.Name, type);
                    }
                })
                .AddGraphlessDBEntitySerializerOptions(o => o.JsonContext = GraphlessDBTestContext.Default)
                .AddLogging(builder => builder.AddProvider(_log))
                .AddGraphlessDBWithInMemoryDB()
                .AddSingleton<IGraphSettingsService>(new Settings(this))
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>();
            var store = services.Last(s => s.ServiceType == typeof(IRDFTripleStore));
            services.AddSingleton<IRDFTripleStore>(provider =>
            {
                _store.Inner = (IRDFTripleStore)ActivatorUtilities.CreateInstance(provider, store.ImplementationType!);
                return _store;
            });
            _services = services.BuildServiceProvider();
        }

        private static CancellationToken Token => CancellationToken.None;

        public void Dispose()
        {
            _services.Dispose();
            _log.Dispose();
        }

        private IGraphQueryService Graph => _services.GetRequiredService<IGraphQueryService>();

        [TestMethod]
        public async Task ClearReadsAndDeletesAPageAtATime()
        {
            var a = NewUser("a");
            await PutAsync(a);
            _store.PageLimit = 2;
            await AssertRequestsAsync(() => Graph.ClearAsync(Token),
                "index 0 app# forward 1000 uncached",
                "write 2 separately",
                "index 0 app# forward 1000 uncached",
                "write 2 separately");

            // A page can be empty, and then there is nothing to delete
            await AssertRequestsAsync(() => Graph.ClearAsync(Token),
                "index 0 app# forward 1000 uncached");

            _partitionCount = 2;
            await AssertRequestsAsync(() => Graph.ClearAsync(Token),
                "index 0 app# forward 1000 uncached",
                "index 1 app# forward 1000 uncached");

            await AssertRequestsAsync(() => Assert.ThrowsExceptionAsync<OperationCanceledException>(() => Graph.ClearAsync(new CancellationToken(true))));
        }

        [TestMethod]
        public async Task EntitiesAreReadWithOneRequest()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            var edge = NewEdge(a, b);
            await PutAsync(a, b, edge);
            foreach (var consistent in new[] { true, false })
            {
                var get = consistent ? "get consistent" : "get";
                await AssertRequestsAsync(() => Graph.GetNodesAsync(new([a.Id, b.Id], consistent), Token),
                    $"{get} app#type#User#<a>, app#type#User#<b>");
                await AssertRequestsAsync(() => Graph.GetNodeAsync(a.Id, consistent, Token),
                    $"{get} app#type#User#<a>");
                await AssertRequestsAsync(() => Graph.TryGetNodeAsync(a.Id, consistent, Token),
                    $"{get} app#type#User#<a>");
                await AssertRequestsAsync(() => Graph.GetVersionedNodesAsync(new([new(a.Id, 0), new(b.Id, 0)], consistent), Token),
                    $"{get} <a> app#blob#User#0, <b> app#blob#User#0");
                await AssertRequestsAsync(() => Graph.GetVersionedNodeAsync(new(a.Id, 0), consistent, Token),
                    $"{get} <a> app#blob#User#0");
                await AssertRequestsAsync(() => Graph.TryGetVersionedNodeAsync(new(a.Id, 0), consistent, Token),
                    $"{get} <a> app#blob#User#0");
                await AssertRequestsAsync(() => Graph.GetEdgesAsync(new([edge.ToEdgeKey()], consistent), Token),
                    $"{get} app#in#User#UserLikesUserEdge#<a>#<b>");
                await AssertRequestsAsync(() => Graph.GetEdgeAsync(edge.ToEdgeKey(), consistent, Token),
                    $"{get} app#in#User#UserLikesUserEdge#<a>#<b>");
                await AssertRequestsAsync(() => Graph.TryGetEdgeAsync(edge.ToEdgeKey(), consistent, Token),
                    $"{get} app#in#User#UserLikesUserEdge#<a>#<b>");
            }

            // Not consistent unless it says so
            await AssertRequestsAsync(() => Graph.GetVersionedNodeAsync(new(a.Id, 0), Token),
                "get <a> app#blob#User#0");
            await AssertRequestsAsync(() => Graph.TryGetVersionedNodeAsync(new(a.Id, 0), Token),
                "get <a> app#blob#User#0");
            await AssertRequestsAsync(() => Graph.TryGetEdgeAsync(edge.ToEdgeKey(), Token),
                "get app#in#User#UserLikesUserEdge#<a>#<b>");

            // Nothing is read for nothing
            await AssertRequestsAsync(() => Graph.TryGetNodesAsync(new([], true), Token));
            await AssertRequestsAsync(() => Graph.TryGetVersionedNodesAsync(new([], true), Token));
            await AssertRequestsAsync(() => Graph.TryGetEdgesAsync(new([], true), Token));
        }

        [TestMethod]
        public async Task WhatIsMissingIsNullOrAnError()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(a);
            var key = new EdgeKey(Likes, a.Id, b.Id);

            Assert.IsNull(await Graph.TryGetNodeAsync(b.Id, true, Token));
            Assert.IsNull(await Graph.TryGetVersionedNodeAsync(new(a.Id, 1), Token));
            Assert.IsNull(await Graph.TryGetVersionedNodeAsync(new(a.Id, 1), true, Token));
            Assert.IsNull(await Graph.TryGetEdgeAsync(key, Token));

            await Assert.ThrowsExceptionAsync<NodesNotFoundException>(() => Graph.GetNodesAsync(new([a.Id, b.Id], true), Token));
            CollectionAssert.AreEqual(new[] { b.Id }, (await Assert.ThrowsExceptionAsync<NodesNotFoundException>(() => Graph.GetNodeAsync(b.Id, true, Token))).NodeIds);
            await Assert.ThrowsExceptionAsync<NodesNotFoundException>(() => Graph.GetVersionedNodesAsync(new([new(a.Id, 0), new(a.Id, 1)], true), Token));
            await Assert.ThrowsExceptionAsync<NodesNotFoundException>(() => Graph.GetVersionedNodeAsync(new(a.Id, 1), true, Token));
            CollectionAssert.AreEqual(new[] { key }, (await Assert.ThrowsExceptionAsync<EdgesNotFoundException>(() => Graph.GetEdgesAsync(new([key], true), Token))).EdgeKeys);
            await Assert.ThrowsExceptionAsync<EdgesNotFoundException>(() => Graph.GetEdgeAsync(key, true, Token));
        }

        [TestMethod]
        public async Task PagesAreReadFromTheIndexAndThenTheTable()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(a, b);
            var first = ConnectionArguments.GetFirst(1);

            await AssertRequestsAsync(() => Graph.GetConnectionByTypeAsync(new(nameof(User), first, true), Token),
                "index 0 app#type#User# forward 1 consistent",
                "get consistent app#type#User#<a>");
            await AssertRequestsAsync(() => Graph.GetConnectionByTypeAsync(new(nameof(User), ConnectionArguments.GetLast(1), false), Token),
                "index 0 app#type#User# backward 1 consistent");
            await AssertRequestsAsync(() => Graph.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, first, true), Token),
                "index 0 app#prop#User#Username# forward 1 consistent",
                "get consistent app#type#User#<a>");
            await AssertRequestsAsync(() => Graph.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, true, first, false), Token),
                "index 0 app#prop#User#Username# backward 1 consistent",
                "get app#type#User#<b>");

            // The index has a row that is no longer there, and one that is there, for the same node
            var row = _store.LastRows[0];
            _store.IndexRows = [row, row with { Predicate = row.Predicate.Replace("#b#", "#c#", StringComparison.Ordinal) }, row with { Predicate = row.Predicate.Replace("#b#", "#d#", StringComparison.Ordinal) }];
            await AssertRequestsAsync(async () =>
            {
                var response = await Graph.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, ConnectionArguments.GetFirst(10), false), Token);
                Assert.AreEqual(1, response.Connection.Edges.Count);
            },
                "index 0 app#prop#User#Username# forward 10 consistent",
                "get app#type#User#<b>",
                "get consistent app#type#User#<b>",
                "get consistent app#prop#User#Username#c#<b>, app#prop#User#Username#d#<b>");
        }

        [TestMethod]
        public async Task RowsThatTheirNodeDoesNotHaveAreLookedForInTheTable()
        {
            var a = NewUser("a");
            await PutAsync(a);
            var request = new GetConnectionByTypeAndPropertyNameRequest(nameof(User), Username, false, ConnectionArguments.GetFirst(10), true);
            await Graph.GetConnectionByTypeAndPropertyNameAsync(request, Token);
            var stored = _store.LastRows.Single();
            stored = stored with { Predicate = stored.Predicate.Replace("#a#", "#b#", StringComparison.Ordinal) };
            await _store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("token", false, [WriteRDFTriple.Create(new AddRDFTriple("T", stored))]), Token);

            // The second is for a node that is not there, and needs no more to be read
            var (missing, c) = (GlobalId.Get<User>("c"), stored with { Subject = GlobalId.Get<User>("c") });
            _store.IndexRows = [stored, c with { Predicate = c.Predicate.Replace(a.Id, missing, StringComparison.Ordinal) }];
            await AssertRequestsAsync(
                async () =>
                {
                    var response = await Graph.GetConnectionByTypeAndPropertyNameAsync(request, Token);
                    Assert.AreEqual(a.Id, response.Connection.Edges.Single().Node.Id);
                },
                "index 0 app#prop#User#Username# forward 10 consistent",
                "get consistent app#type#User#<a>, app#type#User#<c>",
                "get consistent app#prop#User#Username#b#<a>",
                "get consistent app#type#User#<a>");
        }

        [TestMethod]
        public async Task RowsThatCannotBeReadAreErrors()
        {
            var a = NewUser("a");
            await PutAsync(a);
            _store.IndexRows = [new RDFTriple(a.Id, $"app#other#{new string('x', 200)}", string.Empty, string.Empty, "0", null)];
            await Assert.ThrowsExceptionAsync<NotSupportedException>(() => Graph.GetConnectionByTypeAsync(new(nameof(User), ConnectionArguments.Default, true), Token));

            var blob = new RDFTriple(a.Id, "app#blob#User#5", "not an object", "not an object", "0", null);
            await _store.WriteRDFTriplesAsync(new WriteRDFTriplesRequest("token", false, [WriteRDFTriple.Create(new AddRDFTriple("T", blob))]), Token);
            _log.Messages.Clear();
            await Assert.ThrowsExceptionAsync<System.Text.Json.JsonException>(() => Graph.GetVersionedNodeAsync(new(a.Id, 5), Token));
            StringAssert.StartsWith(_log.Messages.Single(), "Could not covert RDFTriple to versioned node", StringComparison.Ordinal);
        }

        [TestMethod]
        public async Task ValuesAreFilteredOnlyIfTheKeyDoesNotSay()
        {
            var a = NewUser("a");
            await PutAsync(a, NewUser("ab"));
            _store.PageLimit = 1;
            var page = ConnectionArguments.GetFirst(3);

            // One request, and what is wanted is all on it, so the next page starts there
            await AssertRequestsAsync(async () =>
            {
                var response = await Graph.GetConnectionByTypePropertyNameAndValueAsync(new(nameof(User), Username, PropertyOperator.StartsWith, "a", false, page, true), Token);
                Assert.IsTrue(response.Connection.PageInfo.HasNextPage);
            },
                "index 0 app#prop#User#Username#a forward 3 consistent",
                "get consistent app#type#User#<a>");
            await AssertRequestsAsync(async () =>
            {
                var response = await Graph.GetConnectionByTypePropertyNameAndValueAsync(new(nameof(User), Username, PropertyOperator.Equals, "a", false, page, true), Token);
                Assert.IsFalse(response.Connection.PageInfo.HasNextPage);
            },
                "index 0 app#prop#User#Username#a# forward 3 consistent",
                "get consistent app#type#User#<a>");

            // A page can be empty and not be the last. There is then nowhere to read on from.
            _store.IndexRows = [];
            _store.HasNextPage = true;
            var empty = await Graph.GetConnectionByTypePropertyNameAndValueAsync(new(nameof(User), Username, PropertyOperator.Equals, "a", false, page, true), Token);
            Assert.AreEqual(new PageInfo(false, false, string.Empty, string.Empty), empty.Connection.PageInfo);

            var error = await Assert.ThrowsExceptionAsync<NotSupportedException>(() => Graph.GetConnectionByTypePropertyNameAndValueAsync(
                new(nameof(User), Username, (PropertyOperator)99, "a", false, page, true), Token));
            Assert.AreEqual("Property operator not supported", error.Message);
        }

        [TestMethod]
        public async Task PageInfoHasTheCursorsOfTheFirstAndLast()
        {
            await PutAsync(NewUser("a"), NewUser("b"), NewUser("c"));
            foreach (var page in new[] { ConnectionArguments.GetFirst(2), ConnectionArguments.GetLast(2) })
            {
                var response = await Graph.GetConnectionByTypeAsync(new(nameof(User), page, true), Token);
                var edges = response.Connection.Edges;
                Assert.AreEqual(new PageInfo(page.First != null, page.Last != null, edges[0].Cursor, edges[1].Cursor), response.Connection.PageInfo);
            }
        }

        [TestMethod]
        public async Task EdgesAreReadFromEachNode()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(a, b, NewEdge(a, b));
            var filter = new EdgeFilterArguments(LikedBy, PropertyOperator.StartsWith, "a");
            var order = new OrderArguments(LikedBy, OrderDirection.Desc);

            await AssertRequestsAsync(() => Graph.GetInAndOutToEdgeConnectionAsync(ToRequest([a, b], Likes), Token),
                "query <a> app#in#User#UserLikesUserEdge# forward 1000 consistent",
                "query <a> app#out#User#UserLikesUserEdge# forward 1000 consistent",
                "query <b> app#in#User#UserLikesUserEdge# forward 1000 consistent",
                "query <b> app#out#User#UserLikesUserEdge# forward 1000 consistent");
            await AssertRequestsAsync(() => Graph.GetInToEdgeConnectionAsync(ToRequest([a], null), Token),
                "query <a> app#in#User# forward 1000 consistent");
            await AssertRequestsAsync(() => Graph.GetOutToEdgeConnectionAsync(ToRequest([a], null), Token),
                "query <a> app#out#User# forward 1000 consistent");
            await AssertRequestsAsync(() => Graph.GetInAndOutToEdgeConnectionAsync(ToRequest([a], Likes, filter, order, ConnectionArguments.GetFirst(5)), Token),
                "query <a> app#inProp#User#UserLikesUserEdge#LikedByUsername#a backward 5 consistent",
                "query <a> app#outProp#User#UserLikesUserEdge#LikedByUsername#a backward 5 consistent");
        }

        [TestMethod]
        public async Task CursorMustBeForAnEdgeOfTheQuery()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(a, b, NewEdge(a, b));
            var filter = new EdgeFilterArguments(LikedBy, PropertyOperator.StartsWith, "a");

            var ins = (await Graph.GetInToEdgeConnectionAsync(ToRequest([a], Likes), Token)).Connection.Edges.Single().Cursor;
            var outs = (await Graph.GetOutToEdgeConnectionAsync(ToRequest([b], Likes), Token)).Connection.Edges.Single().Cursor;
            var inProps = (await Graph.GetInToEdgeConnectionAsync(ToRequest([a], Likes, filter), Token)).Connection.Edges.Single().Cursor;
            var outProps = (await Graph.GetOutToEdgeConnectionAsync(ToRequest([b], Likes, filter), Token)).Connection.Edges.Single().Cursor;
            var node = (await Graph.GetConnectionByTypeAsync(new(nameof(User), ConnectionArguments.Default, true), Token)).Connection.Edges[0].Cursor;

            foreach (var (cursor, isProp) in new[] { (ins, false), (outs, false), (inProps, true), (outProps, true) })
            {
                var after = ConnectionArguments.GetFirst(1, cursor);
                var users = cursor == ins || cursor == inProps ? a : b;
                Assert.IsTrue((await Graph.GetInAndOutToEdgeConnectionAsync(ToRequest([users], Likes, isProp ? filter : null, null, after), Token)).Connection.Edges.IsEmpty);
                var type = await Assert.ThrowsExceptionAsync<NotSupportedException>(() =>
                    Graph.GetInAndOutToEdgeConnectionAsync(ToRequest([users], Likes, isProp ? null : filter, null, after), Token));
                Assert.AreEqual("Cursor type not supported", type.Message);
                var other = await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() =>
                    Graph.GetInAndOutToEdgeConnectionAsync(ToRequest([NewUser("c")], Likes, isProp ? filter : null, null, after), Token));
                Assert.AreEqual("The cursor is not for an edge of these nodes", other.Message);
            }

            var error = await Assert.ThrowsExceptionAsync<NotSupportedException>(() =>
                Graph.GetInToEdgeConnectionAsync(ToRequest([a], Likes, null, null, ConnectionArguments.GetFirst(1, node)), Token));
            Assert.AreEqual("Cursor type not supported", error.Message);
        }

        [TestMethod]
        public async Task RowsThatAreNotForAnEdgeOfTheNodeAreErrors()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(a, b, NewEdge(a, b));
            await Graph.GetInToEdgeConnectionAsync(ToRequest([a], Likes), Token);
            var row = _store.LastRows.Single();

            _store.TableRows = [row with { Subject = b.Id }];
            var subject = await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => Graph.GetInToEdgeConnectionAsync(ToRequest([a], Likes), Token));
            Assert.AreEqual("Invalid predicate for subject", subject.Message);

            _store.TableRows = [row with { Predicate = $"app#other#{new string('x', 200)}" }];
            var predicate = await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => Graph.GetInToEdgeConnectionAsync(ToRequest([a], Likes), Token));
            Assert.AreEqual("Expected HasInEdge, HasInEdgeProp, HasOutEdge or HasOutEdgeProp type", predicate.Message);
        }

        [TestMethod]
        public async Task PutsReadOnlyWhatTheyNeed()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            var edge = NewEdge(a, b);
            await AssertRequestsAsync(() => PutAsync(a, b),
                "write 8");
            await AssertRequestsAsync(() => PutAsync(edge),
                "write 10");

            var changed = edge with { LikedByUsername = "c", UpdatedAt = edge.CreatedAt.AddSeconds(1) };
            await AssertRequestsAsync(() => PutAsync(changed),
                "get consistent app#in#User#UserLikesUserEdge#<a>#<b>, app#out#User#UserLikesUserEdge#<a>#<b>",
                "query <a> app#inProp#User#UserLikesUserEdge# forward 1000 consistent",
                "query <b> app#outProp#User#UserLikesUserEdge# forward 1000 consistent",
                "write 8");
            await AssertRequestsAsync(() => PutAsync(changed with { DeletedAt = edge.CreatedAt.AddSeconds(2) }),
                "get consistent app#in#User#UserLikesUserEdge#<a>#<b>, app#out#User#UserLikesUserEdge#<a>#<b>",
                "query <a> app#inProp#User#UserLikesUserEdge# forward 1000 consistent",
                "query <b> app#outProp#User#UserLikesUserEdge# forward 1000 consistent",
                "write 12");
            await AssertRequestsAsync(() => PutAsync(a.Update() with { Username = "c" }),
                "query <a> app#prop#User# forward 1000 consistent",
                "write 4");
            b = (User)(await Graph.GetNodeAsync(b.Id, true, Token)).Node;
            await AssertRequestsAsync(() => PutAsync([], [b], [], false),
                "write 1");
            Assert.IsNotNull(_store.LastWrite?.Items.Single().CheckRDFTripleVersion);
            await AssertRequestsAsync(() => PutAsync(b.Delete()),
                "query <b> app#prop#User# forward 1000 consistent",
                "write 4");
        }

        [TestMethod]
        public async Task NodesThatNeedNothingToBeReadAreFirst()
        {
            var old = Enumerable.Range(0, 8).Select(i => NewUser($"old{i}")).ToImmutableList();
            var more = Enumerable.Range(0, 8).Select(i => NewUser($"new{i}")).ToImmutableList();
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync([a, b, .. old]);

            await PutAsync([.. old.Select(u => u.Update()), .. more, NewEdge(a, b)]);

            var kinds = _store.LastWrite!.Items.Where(i => i.IncrementAllEdgesVersion != null || (i.Add?.Item ?? i.Update?.Item)?.Predicate.Contains("#type#", StringComparison.Ordinal) == true)
                .Select(i => i.Update == null ? "first" : "last")
                .ToList();
            CollectionAssert.AreEqual(Enumerable.Repeat("first", 10).Concat(Enumerable.Repeat("last", 8)).ToList(), kinds);
        }

        [TestMethod]
        public async Task DeletesLookForOtherEdges()
        {
            var users = Enumerable.Range(0, 4).Select(i => NewUser($"u{i}")).ToImmutableList();
            var edges = Enumerable.Range(1, 3).Select(i => NewEdge(users[0], users[i])).ToImmutableList();
            await PutAsync([.. users]);
            await PutAsync([.. edges]);
            var stored = (await Graph.GetNodeAsync(users[0].Id, true, Token)).Node;
            var removed = edges.Select(e => (IEntity)(e with { DeletedAt = e.CreatedAt.AddSeconds(1) })).ToImmutableList();
            var ends = users.Skip(1).Select(u => u.Id).ToImmutableList();

            // An edge that is not deleted, or is added
            await AssertRefusedAsync("A node cannot be deleted while it has edges, unless they are deleted in the same request", [stored.Delete(), .. removed.Skip(1)], [], ends);
            await AssertRefusedAsync(
                "A node cannot be deleted while it has edges, unless they are deleted in the same request",
                [stored.Delete(), .. removed.Skip(1), edges[0] with { UpdatedAt = edges[0].CreatedAt.AddSeconds(1) }], [], ends);

            // The number of its edges matters only if the caller gives it
            var stale = stored with { Version = stored.Version with { AllEdgesVersion = 0 } };
            await AssertRequestsAsync(() => Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => PutAsync([stale.Delete()], [stale], [], false)),
                "get consistent app#type#User#<u0>");
            _store.PageLimit = 1;
            _store.Log.Clear();
            await PutAsync([stale.Delete(), .. removed, NewEdge(users[1], users[2])], [], ends, false);
            var requests = _store.Log.Where(r => r.Contains("app#in#User# ", StringComparison.Ordinal) || r.Contains("app#out#User# ", StringComparison.Ordinal));
            Assert.AreEqual(string.Join('\n', [
                "query <u0> app#in#User# forward 4 consistent",
                "query <u0> app#in#User# after app#in#User#UserLikesUserEdge#<u0>#<u1> forward 4 consistent",
                "query <u0> app#in#User# after app#in#User#UserLikesUserEdge#<u0>#<u2> forward 4 consistent",
                "query <u0> app#out#User# forward 4 consistent"]), string.Join('\n', requests));
        }

        [TestMethod]
        public async Task EmptyPageThatIsNotTheLastEndsTheSearchForOtherEdges()
        {
            var a = NewUser("a");
            await PutAsync(a);
            _store.EmptyPrefix = "app#in#";
            await PutAsync([a.Delete()], [], [], false);
            Assert.IsNull(await Graph.TryGetNodeAsync(a.Id, true, Token));
        }

        [TestMethod]
        public async Task PutsThatCannotBeDoneSayWhy()
        {
            var (a, b) = (NewUser("a"), NewUser("b"));
            await AssertRefusedAsync("Checking node and edges on a new entity is not supported", [a], [a], []);
            await PutAsync(a, b);
            await AssertRefusedAsync(
                "Specify WithoutNodeEdgeChecks or all nodes which have edge updates must be supplied in either PutEntities or CheckNodes",
                [NewEdge(a, b)], [], []);
        }

        [TestMethod]
        public async Task EdgeOfABusyNodeIsReadFromTheOther()
        {
            var users = Enumerable.Range(0, 4).Select(i => NewUser($"u{i}")).ToImmutableList();
            var edges = Enumerable.Range(1, 3).Select(i => NewEdge(users[0], users[i])).ToImmutableList();
            await PutAsync([.. users, .. edges]);
            _store.PageLimit = 2;
            foreach (var edge in edges.Reverse())
            {
                // The first two pages of each. All of those for the other node have then been read, and give the rest of the busy one's.
                var name = $"<{edge.LikesUsername}>";
                var rest = name == "<u1>" ? ["LikesUsername#u1"] : new[] { "LikedByUsername#u0", $"LikesUsername#{name.Trim('<', '>')}" };
                await AssertRequestsAsync(
                    () => PutAsync(edge with { LikesUsername = "c", UpdatedAt = edge.CreatedAt.AddSeconds(1) }),
                    $"get consistent app#in#User#UserLikesUserEdge#<u0>#{name}, app#out#User#UserLikesUserEdge#<u0>#{name}",
                    "query <u0> app#inProp#User#UserLikesUserEdge# forward 1000 consistent",
                    $"query {name} app#outProp#User#UserLikesUserEdge# forward 1000 consistent",
                    "query <u0> app#inProp#User#UserLikesUserEdge# after app#inProp#User#UserLikesUserEdge#CreatedAt#<date>#<u0>#<u2> forward 1000 consistent",
                    $"query {name} app#outProp#User#UserLikesUserEdge# after app#outProp#User#UserLikesUserEdge#LikedByUsername#u0#<u0>#{name} forward 1000 consistent",
                    $"get consistent {string.Join(", ", rest.Select(r => $"app#inProp#User#UserLikesUserEdge#{r}#<u0>#{name}"))}",
                    "write 8");
            }
        }

        [TestMethod]
        public async Task NothingMoreIsReadOnceAllOfAnEdgeIsFound()
        {
            var users = Enumerable.Range(0, 4).Select(i => NewUser($"u{i}")).ToImmutableList();
            var edges = Enumerable.Range(1, 3).Select(i => NewEdge(users[0], users[i])).ToImmutableList();
            await PutAsync([.. users, .. edges]);
            _store.PageLimit = 7;
            await AssertRequestsAsync(
                () => PutAsync(edges[0] with { LikesUsername = "c", UpdatedAt = edges[0].CreatedAt.AddSeconds(1) }),
                "get consistent app#in#User#UserLikesUserEdge#<u0>#<u1>, app#out#User#UserLikesUserEdge#<u0>#<u1>",
                "query <u0> app#inProp#User#UserLikesUserEdge# forward 1000 consistent",
                "query <u1> app#outProp#User#UserLikesUserEdge# forward 1000 consistent",
                "write 8");
        }

        private async Task AssertRefusedAsync(string message, ImmutableList<IEntity> entities, ImmutableList<INode> checks, ImmutableList<string> unprotected)
        {
            _store.LastWrite = null;
            var error = await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => PutAsync(entities, checks, unprotected, false));
            Assert.AreEqual(message, error.Message);
            Assert.IsNull(_store.LastWrite);
        }

        private async Task AssertRequestsAsync(Func<Task> runAsync, params string[] expected)
        {
            _store.Log.Clear();
            await runAsync();
            Assert.AreEqual(string.Join('\n', expected), string.Join('\n', _store.Log));
        }

        private Task PutAsync(params IEntity[] entities)
        {
            return PutAsync([.. entities], [], [], true);
        }

        private Task PutAsync(ImmutableList<IEntity> entities, ImmutableList<INode> checks, ImmutableList<string> unprotected, bool withoutChecks)
        {
            return Graph.PutAsync(new PutRequest(MutationId.Create(Guid.NewGuid().ToString()), entities, checks, [], unprotected, withoutChecks), Token);
        }

        private static User NewUser(string name)
        {
            return User.New(name) with { Id = GlobalId.Get<User>(name) };
        }

        private static UserLikesUserEdge NewEdge(User inNode, User outNode)
        {
            var now = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            return UserLikesUserEdge.New(inNode, outNode) with { CreatedAt = now, UpdatedAt = now };
        }

        private ToEdgeQueryRequest ToRequest(
            ImmutableList<User> users, string? edgeType, EdgeFilterArguments? filter = null, OrderArguments? order = null, ConnectionArguments? page = null)
        {
            var serializer = _services.GetRequiredService<IGraphCursorSerializationService>();
            var nodes = users
                .Select(u => new RelayEdge<INode>(serializer.Serialize(Cursor.Create(CursorNode.Empty with { HasType = new HasTypeCursor(u.Id, "0", []) })), u))
                .ToImmutableList();
            return new ToEdgeQueryRequest(nameof(User), edgeType, new Connection<RelayEdge<INode>, INode>(nodes, PageInfo.Empty), order, filter, page, true);
        }

        private sealed class Settings(EveryRequestTests test) : IGraphSettingsService
        {
            public GraphSettings GetGraphSettings()
            {
                return new GraphSettings("T", "app", test._partitionCount, "ByPredicate", "ByObject");
            }
        }

        private sealed class MessageLog : ILoggerProvider, ILogger
        {
            public List<string> Messages { get; } = [];

            public ILogger CreateLogger(string categoryName)
            {
                return this;
            }

            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
            {
                return null;
            }

            public bool IsEnabled(LogLevel logLevel)
            {
                return true;
            }

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                Messages.Add(formatter(state, exception));
            }

            public void Dispose()
            {
            }
        }

        /// <summary>
        /// Writes down each request, with the names of users for their ids. Can also give few rows at a time, or other rows.
        /// </summary>
        private sealed class LoggingStore : IRDFTripleStore
        {
            public IRDFTripleStore Inner { get; set; } = null!;

            public List<string> Log { get; } = [];

            public int PageLimit { get; set; } = int.MaxValue;

            public ImmutableList<RDFTriple>? IndexRows { get; set; }

            public ImmutableList<RDFTriple>? TableRows { get; set; }

            public bool HasNextPage { get; set; }

            // Queries for what begins with this find nothing, but say that there is more
            public string? EmptyPrefix { get; set; }

            public ImmutableList<RDFTriple> LastRows { get; private set; } = [];

            public WriteRDFTriplesRequest? LastWrite { get; set; }

            public async Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
                QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
            {
                Add($"index {request.Partition} {request.PredicateBeginsWith}{After(request.ExclusiveStartKey?.Predicate)}{Direction(request.ScanIndexForward)} {request.Limit}"
                    + $"{(request.ConsistentRead ? " consistent" : string.Empty)}{(request.DisableInconsistentCacheRead ? " uncached" : string.Empty)}");
                var response = await Inner.QueryRDFTriplesByPartitionAndPredicateAsync(request with { Limit = Math.Min(request.Limit, PageLimit) }, cancellationToken);
                LastRows = IndexRows ?? response.Items;
                return response with { Items = LastRows, HasNextPage = response.HasNextPage || HasNextPage };
            }

            public async Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                Add($"query {request.Subject} {request.PredicateBeginsWith}{After(request.ExclusiveStartKey?.Predicate)}{Direction(request.ScanIndexForward)} {request.Limit}"
                    + $"{(request.ConsistentRead ? " consistent" : string.Empty)}{(request.DisableInconsistentCacheRead ? " uncached" : string.Empty)}");
                if (EmptyPrefix != null && request.PredicateBeginsWith.StartsWith(EmptyPrefix, StringComparison.Ordinal))
                {
                    return new QueryRDFTriplesResponse([], true, RDFTripleStoreConsumedCapacity.None());
                }

                var response = await Inner.QueryRDFTriplesAsync(request with { Limit = Math.Min(request.Limit, PageLimit) }, cancellationToken);
                LastRows = TableRows ?? response.Items;
                return response with { Items = LastRows };
            }

            public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                Add($"get{(request.ConsistentRead ? " consistent" : string.Empty)} {string.Join(", ", request.Keys.Select(k => k.Predicate.Contains(k.Subject, StringComparison.Ordinal) ? k.Predicate : $"{k.Subject} {k.Predicate}"))}");
                return Inner.GetRDFTriplesAsync(request, cancellationToken);
            }

            public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                LastWrite = request;
                Add($"write {request.Items.Count}{(request.DisableTransaction ? " separately" : string.Empty)}");
                return Inner.WriteRDFTriplesAsync(request, cancellationToken);
            }

            public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return Inner.ScanRDFTriplesAsync(request, cancellationToken);
            }

            public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
            {
                return Inner.RunHouseKeepingAsync(cancellationToken);
            }

            private static string After(string? predicate)
            {
                return predicate == null ? string.Empty : $" after {predicate}";
            }

            private static string Direction(bool forward)
            {
                return forward ? " forward" : " backward";
            }

            private void Add(string text)
            {
                foreach (var name in new[] { "a", "b", "c", "ab", "u0", "u1", "u2", "u3" })
                {
                    text = text.Replace(GlobalId.Get<User>(name), $"<{name}>", StringComparison.Ordinal);
                }

                text = Regex.Replace(text, "CreatedAt#[^#]+", "CreatedAt#<date>");
                lock (Log)
                {
                    Log.Add(text);
                }
            }
        }
    }
}
