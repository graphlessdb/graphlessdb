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
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    /// <summary>
    /// What the graph promises, whichever store it uses. The numbers are those in src/Verification/BUGS.md.
    /// </summary>
    [TestClass]
    public abstract partial class GraphContractTests
    {
        private const string Username = nameof(User.Username);
        private const string Likes = nameof(UserLikesUserEdge);

        private readonly HashSet<string> _notQueryable = [];
        private string _graphName = "app";

        // What to do when a write has read what it needs
        private Action? _beforeWrite;

        // What to do after each of the next reads of these types. The requests that it makes are not counted.
        private ImmutableList<(Type Request, Func<Task> RunAsync)> _afterReads = [];

        // The most rows that a query for one node returns
        private int _pageLimit = int.MaxValue;

        protected virtual string TableName => "TestTable";

        private static CancellationToken Token => CancellationToken.None;

        protected abstract IServiceCollection ConfigureGraphDBServices(IServiceCollection services);

        [TestMethod]
        public async Task Bug65ClearLeavesOtherGraphsAlone()
        {
            var services = CreateServices();
            var (ours, theirs) = (NewUser("ours"), NewUser("theirs"));
            await PutAsync(services, ours);
            _graphName = "app2";
            await PutAsync(services, theirs);
            _graphName = "app";

            await RunAsync(services, async g => { await g.ClearAsync(Token); return 0; });

            Assert.IsNull(await TryGetAsync(services, ours.Id));
            _graphName = "app2";
            Assert.IsNotNull(await TryGetAsync(services, theirs.Id));
        }

        [TestMethod]
        [DataRow(1, true)]
        [DataRow(2, true)]
        [DataRow(10, true)]
        [DataRow(1, false)]
        [DataRow(2, false)]
        [DataRow(10, false)]
        public async Task Bug66InAndOutEdgesIncludeBoth(int pageSize, bool forward)
        {
            var services = CreateServices();
            var users = Enumerable.Range(0, 5).Select(i => NewUser($"u{i}", $"id{i}")).ToImmutableList();
            await PutAsync(services, [.. users]);
            foreach (var (from, to) in new[] { (0, 2), (1, 2), (2, 2), (2, 3), (2, 4) })
            {
                await PutWithoutChecksAsync(services, UserLikesUserEdge.New(users[from], users[to]));
            }

            foreach (var order in new[] { null, new OrderArguments(nameof(UserLikesUserEdge.LikesUsername), OrderDirection.Asc) })
            {
                var edges = await ReadEdgePagesAsync(services, (g, r) => g.GetInAndOutToEdgeConnectionAsync(r, Token), users[2], Likes, order, pageSize, forward);
                var names = edges.Select(e => $"{Name(users, e.InId)}>{Name(users, e.OutId)}").ToList();
                Assert.AreEqual("u0>u2,u1>u2,u2>u2,u2>u3,u2>u4", string.Join(",", names.Order(StringComparer.Ordinal)));
            }
        }

        [TestMethod]
        [DataRow(1)]
        [DataRow(2)]
        [DataRow(3)]
        public async Task Bug67PagesCanBeReadBackFromAnyCursor(int partitionCount)
        {
            var services = CreateServices(partitionCount);
            for (var i = 0; i < 9; i++)
            {
                await PutAsync(services, NewUser($"name{i}", $"id{i}"));
            }

            foreach (var query in new Func<IGraphQueryService, ConnectionArguments, Task<GetConnectionResponse>>[]
            {
                (g, page) => g.GetConnectionByTypeAsync(new(nameof(User), page, true), Token),
                (g, page) => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, page, true), Token),
                (g, page) => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, true, page, true), Token),
                (g, page) => g.GetConnectionByTypePropertyNameAndValueAsync(new(nameof(User), Username, PropertyOperator.StartsWith, "name", false, page, true), Token),
                (g, page) => g.GetConnectionByTypePropertyNameAndValuesAsync(new(nameof(User), Username, PropertyOperator.StartsWith, ["name1", "name3", "name4", "name7"], false, page, true), Token),
            })
            {
                var all = (await RunAsync(services, g => query(g, ConnectionArguments.GetFirst(100)))).Connection.Edges;
                Assert.IsTrue(all.Count >= 4);
                for (var i = 0; i < all.Count; i++)
                {
                    var forward = await ReadPagesAsync(services, query, 2, true, all[i].Cursor);
                    Assert.AreEqual(Show(all.Skip(i + 1)), Show(forward), $"Forward from {i}");
                    var backward = await ReadPagesAsync(services, query, 2, false, all[i].Cursor);
                    Assert.AreEqual(Show(all.Take(i).Reverse()), Show(backward), $"Backward from {i}");
                }
            }
        }

        [TestMethod]
        [DataRow(1, true)]
        [DataRow(2, true)]
        [DataRow(2, false)]
        public async Task Bug68EdgesOfEveryTypeCanBePaged(int pageSize, bool forward)
        {
            var services = CreateServices();
            var users = Enumerable.Range(0, 4).Select(i => NewUser($"u{i}", $"id{i}")).ToImmutableList();
            var car = Car.New("model");
            await PutAsync(services, [.. users, car]);
            await PutWithoutChecksAsync(services, UserOwnsCarEdge.New(users[0].Id, car.Id));
            foreach (var (from, to) in new[] { (0, 1), (0, 2), (0, 3), (1, 2), (3, 0) })
            {
                await PutWithoutChecksAsync(services, UserLikesUserEdge.New(users[from], users[to]));
            }

            var edges = await ReadEdgePagesAsync(services, (g, r) => g.GetInToEdgeConnectionAsync(r, Token), users[0], null, null, pageSize, forward);
            Assert.AreEqual(4, edges.Count);
            Assert.AreEqual(4, edges.Distinct().Count());

            // From more than one node
            var several = await ReadPagesOfEdgesAsync(services, (g, r) => g.GetInToEdgeConnectionAsync(r, Token), [users[0], users[1], users[3]], null, null, pageSize, forward);
            Assert.AreEqual(6, several.Distinct().Count());
            Assert.AreEqual(6, several.Count);

            edges = await ReadEdgePagesAsync(services, (g, r) => g.GetOutToEdgeConnectionAsync(r, Token), users[2], null, null, pageSize, forward);
            Assert.AreEqual("id0,id1", string.Join(",", edges.Select(e => GlobalId.Parse(e.InId).Id).Order(StringComparer.Ordinal)));
        }

        [TestMethod]
        public async Task Bug69NodeMatchingTwoValuesIsReturnedOnce()
        {
            var services = CreateServices(2);
            await PutAsync(services, NewUser("ann"), NewUser("anna"), NewUser("bob"));
            foreach (var values in "ann,anna;anna,ann;ann,ann".Split(';').Select(v => v.Split(',')))
            {
                var nodes = await ReadPagesAsync(
                    services,
                    (g, page) => g.GetConnectionByTypePropertyNameAndValuesAsync(new(nameof(User), Username, PropertyOperator.StartsWith, [.. values], false, page, true), Token),
                    1,
                    true);
                Assert.AreEqual("ann,anna", Show(nodes));
            }
        }

        [TestMethod]
        public async Task Bug70PropertyCanHaveAHash()
        {
            var services = CreateServices(2);
            await PutAsync(services, NewUser("a"), NewUser("a#b"), NewUser("a#c#"), NewUser("b"));
            var nodes = await ReadPagesAsync(
                services,
                (g, page) => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, page, true), Token),
                1,
                true);
            Assert.AreEqual("a,a#b,a#c#,b", string.Join(",", nodes.Select(n => ((User)n.Node).Username).Order(StringComparer.Ordinal)));
            Assert.AreEqual(4, nodes.Count);
        }

        [TestMethod]
        public async Task Bug71LongValuesCanBeFound()
        {
            var services = CreateServices();
            var name = new string('x', 150);
            var (a, b) = (NewUser(name), NewUser("b"));
            await PutAsync(services, a, b);
            await PutWithoutChecksAsync(services, UserLikesUserEdge.New(a, b));

            var response = await RunAsync(services, g => g.GetConnectionByTypePropertyNameAndValueAsync(
                new(nameof(User), Username, PropertyOperator.Equals, name, false, ConnectionArguments.GetFirst(5), true), Token));
            Assert.AreEqual(1, response.Connection.Edges.Count);

            var edges = await RunAsync(services, g => g.GetInToEdgeConnectionAsync(
                new(nameof(User), Likes, Nodes(a), null, new EdgeFilterArguments(nameof(UserLikesUserEdge.LikedByUsername), PropertyOperator.Equals, name), ConnectionArguments.GetFirst(5), true), Token));
            Assert.AreEqual(1, edges.Connection.Edges.Count);
        }

        [TestMethod]
        [DataRow(1, true)]
        [DataRow(2, true)]
        [DataRow(1, false)]
        public async Task Bug71LongValuesWithTheSameBeginningAreToldApart(int pageSize, bool forward)
        {
            // Only the first 100 characters are in the key
            var services = CreateServices();
            var start = new string('x', 120);
            var users = Enumerable.Range(0, 9).Select(i => NewUser($"{start}{i % 3}{i}")).ToImmutableList();
            var hub = NewUser("hub");
            await PutAsync(services, [hub, .. users]);
            foreach (var user in users)
            {
                await PutWithoutChecksAsync(services, UserLikesUserEdge.New(hub, user));
            }

            foreach (var (propertyOperator, value, expected) in new[]
            {
                (PropertyOperator.StartsWith, $"{start}1", "1,4,7"),
                (PropertyOperator.StartsWith, $"{start}28", "8"),
                (PropertyOperator.StartsWith, start, "0,1,2,3,4,5,6,7,8"),
                (PropertyOperator.StartsWith, $"{start}9", ""),
                (PropertyOperator.Equals, $"{start}25", "5"),
                (PropertyOperator.Equals, $"{start}2", ""),
            })
            {
                var nodes = await ReadPagesAsync(
                    services,
                    (g, page) => g.GetConnectionByTypePropertyNameAndValueAsync(new(nameof(User), Username, propertyOperator, value, false, page, true), Token),
                    pageSize,
                    forward);
                Assert.AreEqual(expected, Show(nodes.Select(n => ((User)n.Node).Username[^1..])), $"{propertyOperator} {value[120..]}");

                var edges = await RunAsync(services, g => g.GetInToEdgeConnectionAsync(
                    new(nameof(User), Likes, Nodes(hub), null, new EdgeFilterArguments(nameof(UserLikesUserEdge.LikesUsername), propertyOperator, value), ConnectionArguments.GetFirst(50), true), Token));
                Assert.AreEqual(expected.Length == 0 ? 0 : expected.Split(',').Length, edges.Connection.Edges.Count, $"Edges {propertyOperator} {value[120..]}");
            }
        }

        // It used to read on from the cursor, in the wrong direction
        [TestMethod]
        public async Task Bug147CursorForTheOtherDirectionIsRefused()
        {
            var services = CreateServices();
            for (var i = 0; i < 5; i++)
            {
                await PutAsync(services, NewUser($"name{i}", $"id{i}"));
            }

            Task<string> ReadAsync(ConnectionArguments page)
            {
                return RunAsync(
                services, async g => Show((await g.GetConnectionByTypeAsync(new(nameof(User), page, true), Token)).Connection.Edges));
            }

            var cursor = (await RunAsync(services, g => g.GetConnectionByTypeAsync(new(nameof(User), ConnectionArguments.GetFirst(3), true), Token))).Connection.PageInfo.EndCursor;
            Assert.AreEqual("name3,name4", await ReadAsync(new ConnectionArguments(first: 2, after: cursor)));
            Assert.AreEqual("name1,name0", await ReadAsync(new ConnectionArguments(last: 2, before: cursor)));
            Assert.AreEqual("name3,name4", await ReadAsync(new ConnectionArguments(first: int.MaxValue, after: cursor)));
            Assert.AreEqual(string.Empty, await ReadAsync(ConnectionArguments.GetFirst(0)));
            var wrong = new List<string>();
            foreach (var page in new Func<ConnectionArguments>[] { () => new(first: 2, before: cursor), () => new(last: 2, after: cursor), () => new(first: -1), () => new(last: -2) })
            {
                try
                {
                    wrong.Add(await ReadAsync(page()));
                }
                catch (ArgumentException)
                {
                }
            }

            Assert.AreEqual(string.Empty, string.Join(" and ", wrong));
        }

        [TestMethod]
        public async Task CursorOfAnEdgeHasItsNodeAsItsParent()
        {
            var services = CreateServices();
            var (a, b, c) = (NewUser("a"), NewUser("b"), NewUser("c"));
            await PutAsync(services, a, b, c);
            await PutWithoutChecksAsync(services, UserLikesUserEdge.New(a, c), UserLikesUserEdge.New(b, a), UserLikesUserEdge.New(b, c));
            var response = await RunAsync(services, g => g.GetInToEdgeConnectionAsync(
                new(nameof(User), Likes, Nodes(a, b), null, null, ConnectionArguments.GetFirst(5), true), Token));
            foreach (var edge in response.Connection.Edges)
            {
                var cursor = JsonSerializer.Deserialize(Convert.FromBase64String(edge.Cursor), GraphCursorJsonSerializerContext.Default.Cursor)!;
                var parent = cursor.GetSubTree(cursor.GetChildNodeKeys(cursor.GetRootKey()).Single()).GetRootNode();
                Assert.AreEqual(edge.Node.InId, parent.HasType!.Subject);
            }

            Assert.AreEqual(3, response.Connection.Edges.Count);
        }

        [TestMethod]
        public async Task RowsAreReadHoweverManyPagesTheyAreOn()
        {
            var services = CreateServices();
            var (a, b, c, d) = (NewUser("a"), NewUser("b"), NewUser("c"), NewUser("d"));
            var car = Car.New("model");
            await PutAsync(services, a, b, c, d, car);
            await PutWithoutChecksAsync(services, UserLikesUserEdge.New(a, b), UserLikesUserEdge.New(a, c), UserLikesUserEdge.New(a, d), UserLikesUserEdge.New(b, d), UserLikesUserEdge.New(c, d));
            _pageLimit = 1;
            foreach (var (from, to) in new[] { (a, b), (a, d), (c, d) })
            {
                var key = new EdgeKey(Likes, from.Id, to.Id);
                var edge = (UserLikesUserEdge)(await RunAsync(services, g => g.GetEdgeAsync(key, true, Token))).Node;
                await PutWithoutChecksAsync(services, edge with { LikedByUsername = "changed", UpdatedAt = edge.UpdatedAt.AddSeconds(1) });
                foreach (var id in new[] { from.Id, to.Id })
                {
                    var rows = (await CurrentRowsAsync(services, id)).Where(p => p.EndsWith($"#{from.Id}#{to.Id}", StringComparison.Ordinal)).ToList();
                    Assert.AreEqual(1, rows.Count(p => p.Contains($"#{nameof(UserLikesUserEdge.LikedByUsername)}#", StringComparison.Ordinal)), Show(rows));
                }
            }

            // Another row for it, as was left behind by bug 75
            await RunStoreAsync(services, s => s.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest(
                    Guid.NewGuid().ToString(),
                    false,
                    [WriteRDFTriple.Create(new AddRDFTriple(TableName, new RDFTriple(car.Id, new HasProp("app", nameof(Car), nameof(Car.Model), "old", car.Id).ToString(), "old", "old", "0", null)))]),
                Token));
            var current = (Car)(await TryGetAsync(services, car.Id))!;
            await PutWithoutChecksAsync(services, current.Delete());
            Assert.AreEqual(0, (await CurrentRowsAsync(services, car.Id)).Count(p => p.Contains("#prop#", StringComparison.Ordinal)));
        }

        [TestMethod]
        public async Task Bug72LongValueCanEndWithinACharacter()
        {
            // The first 100 UTF-16 units end between the two that make the emoji
            var services = CreateServices();
            var user = NewUser(new string('x', 99) + "\ud83d\ude00");
            await PutAsync(services, user);
            await PutAsync(services, user.Update());
            await PutAsync(services, user.Update().Update() with { Username = "short" });
            var nodes = await ReadPagesAsync(
                services,
                (g, page) => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, page, true), Token),
                5,
                true);
            Assert.AreEqual("short", Show(nodes));
        }

        [TestMethod]
        [DataRow(1)]
        [DataRow(3)]
        public async Task Bug73TextIsInTheOrderOfItsBytes(int partitionCount)
        {
            // UTF-16 puts the emoji first, but UTF-8, which DynamoDB uses, puts it last
            var services = CreateServices(partitionCount);
            for (var i = 0; i < 4; i++)
            {
                await PutAsync(services, NewUser($"\ud83d\ude00{i}"), NewUser($"\uff01{i}"), NewUser($"a{i}"));
            }

            var nodes = await ReadPagesAsync(
                services,
                (g, page) => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, page, true), Token),
                2,
                true);
            Assert.AreEqual(
                string.Join(",", "a,\uff01,\ud83d\ude00".Split(',').SelectMany(c => Enumerable.Range(0, 4).Select(i => $"{c}{i}"))),
                Show(nodes));
        }

        [TestMethod]
        public async Task Bug74EdgeOfABusyNodeCanBeUpdated()
        {
            // Each edge has 3 properties, so there are more than the 1,000 that are read at a time
            var services = CreateServices();
            var hub = NewUser("hub");
            var others = Enumerable.Range(0, 340).Select(i => NewUser($"u{i:D3}", $"id{i:D3}")).ToImmutableList();
            await PutAsync(services, hub);
            foreach (var batch in others.Chunk(10))
            {
                await PutWithoutChecksAsync(services, [.. batch, .. batch.Select(o => UserLikesUserEdge.New(hub, o))]);
            }

            var last = others[^1];
            var key = new EdgeKey(Likes, hub.Id, last.Id);
            var edge = (UserLikesUserEdge)(await RunAsync(services, g => g.GetEdgeAsync(key, true, Token))).Node;
            await PutWithoutChecksAsync(services, edge with { LikedByUsername = "zz", UpdatedAt = edge.UpdatedAt.AddSeconds(1) });
            edge = edge with { LikedByUsername = "zzz", UpdatedAt = edge.UpdatedAt.AddSeconds(2) };
            await PutWithoutChecksAsync(services, edge);
            Assert.AreEqual(edge, (await RunAsync(services, g => g.GetEdgeAsync(key, true, Token))).Node);
        }

        [TestMethod]
        public async Task Bug75DeletedEdgeLeavesNothing()
        {
            var services = CreateServices();
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(services, a, b);
            var edge = UserLikesUserEdge.New(a, b) with { LikedByUsername = null! };
            await PutWithoutChecksAsync(services, edge);
            await PutWithoutChecksAsync(services, edge with { LikedByUsername = "set later", UpdatedAt = edge.UpdatedAt.AddSeconds(1) });

            // By someone who has not seen the update
            await PutWithoutChecksAsync(services, edge with { DeletedAt = DateTime.UtcNow });

            Assert.AreEqual(0, (await CurrentRowsAsync(services, a.Id)).Count(p => p.Contains("Prop#", StringComparison.Ordinal)));
            Assert.AreEqual(0, (await CurrentRowsAsync(services, b.Id)).Count(p => p.Contains("Prop#", StringComparison.Ordinal)));
        }

        [TestMethod]
        public async Task Bug75DeletedNodeLeavesNothing()
        {
            var services = CreateServices();
            var user = NewUser("a");
            await PutAsync(services, user);

            // The schema has changed since
            _notQueryable.Add(Username);
            await PutAsync(services, user.Delete());
            Assert.AreEqual("app#blob#User#0,app#blob#User#1", string.Join(",", await CurrentRowsAsync(services, user.Id)));
        }

        [TestMethod]
        public async Task Bug76UpdateKeepsTheWholeValue()
        {
            var services = CreateServices();
            var user = NewUser(new string('x', 100) + "old");
            await PutAsync(services, user);
            await PutAsync(services, user.Update() with { Username = new string('x', 100) + "new" });
            var rows = await RunStoreAsync(services, s => s.QueryRDFTriplesAsync(
                new QueryRDFTriplesRequest(TableName, user.Id, "app#prop#User#Username#", null, true, 5, true, true), Token));
            StringAssert.EndsWith(rows.Items.Single().Object, "new", StringComparison.Ordinal);
        }

        [TestMethod]
        public async Task Bug83EdgeCannotBeCreatedToANodeBeingDeleted()
        {
            var services = CreateServices();
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(services, a, b);
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(
                () => PutWithoutChecksAsync(services, a.Delete(), UserLikesUserEdge.New(a, b)));
            Assert.IsNotNull(await TryGetAsync(services, a.Id));
        }

        [TestMethod]
        public async Task Bug84EdgeCanBeDeletedTwiceInASecond()
        {
            var services = CreateServices();
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(services, a, b);
            var time = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            for (var i = 0; i < 2; i++)
            {
                var created = time.AddMilliseconds(10 * i);
                var edge = UserLikesUserEdge.New(a, b) with { CreatedAt = created, UpdatedAt = created };
                await PutWithoutChecksAsync(services, edge);
                await PutWithoutChecksAsync(services, edge with { DeletedAt = created.AddMilliseconds(5) });
            }
        }

        [SuppressMessage("Reliability", "CA2025:Ensure tasks using IDisposable instances complete before the instances are disposed", Justification = "Every task is awaited before the end of the test.")]
        [TestMethod]
        public async Task Bug85ConcurrentEdgeUpdatesLeaveOneOfThem()
        {
            // Both read the edge's properties before either writes
            var services = CreateServices();
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(services, a, b);
            var edge = UserLikesUserEdge.New(a, b);
            await PutWithoutChecksAsync(services, edge);
            using var writers = new Barrier(2);
            _beforeWrite = () => writers.SignalAndWait(TimeSpan.FromSeconds(10));
            var changed = edge with { UpdatedAt = edge.UpdatedAt.AddSeconds(1) };
            var updates = new[] { changed with { LikedByUsername = "x" }, changed with { LikesUsername = "y" } }
                .Select(e => Task.Run(() => PutWithoutChecksAsync(services, e)))
                .ToList();
            foreach (var update in updates)
            {
                try
                {
                    await update;
                }
                catch (GraphlessDBConcurrencyException)
                {
                    // The other was first
                }
            }

            _beforeWrite = null;
            Assert.IsTrue(updates.Exists(u => u.IsCompletedSuccessfully));
            var stored = (UserLikesUserEdge)(await RunAsync(services, g => g.GetEdgeAsync(new EdgeKey(Likes, a.Id, b.Id), true, Token))).Node;
            var values = (await CurrentRowsAsync(services, a.Id)).Where(p => p.Contains("#inProp#", StringComparison.Ordinal)).Select(p => p.Split('#')[5]);
            Assert.AreEqual(Show([SortableDate(stored.CreatedAt), stored.LikedByUsername, stored.LikesUsername]), Show(values));
        }

        [TestMethod]
        public async Task Bug86NodeWithEdgesCannotBeDeleted()
        {
            var services = CreateServices();
            var (a, b, c) = (NewUser("a"), NewUser("b"), NewUser("c"));
            await PutAsync(services, a, b, c);
            var edges = new[] { UserLikesUserEdge.New(a, b), UserLikesUserEdge.New(c, a), UserLikesUserEdge.New(a, a) };
            await PutWithoutChecksAsync(services, [.. edges]);
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => PutAsync(services, a.Delete()));
            var current = (await TryGetAsync(services, a.Id))!;
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => PutAsync(services, [current.Delete()], [current]));

            // With its edges, it can be
            var deleted = edges.Select(e => (IEntity)(e with { DeletedAt = DateTime.UtcNow }));
            await PutAsync(services, [current.Delete(), .. deleted], [current, (await TryGetAsync(services, b.Id))!, (await TryGetAsync(services, c.Id))!]);
            Assert.IsNull(await TryGetAsync(services, a.Id));
            Assert.AreEqual(0, (await CurrentRowsAsync(services, c.Id)).Count(p => p.Contains("#in", StringComparison.Ordinal)));
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Bug86EdgesInEitherDirectionPreventDeletion(bool isIn)
        {
            var services = CreateServices();
            var (a, b) = (NewUser("a"), NewUser("b"));
            await PutAsync(services, a, b);
            await PutWithoutChecksAsync(services, isIn ? UserLikesUserEdge.New(a, b) : UserLikesUserEdge.New(b, a));
            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => PutAsync(services, a.Delete()));
            Assert.IsNotNull(await TryGetAsync(services, a.Id));

            // Unless asked not to check that node
            async Task DeleteAsync(params string[] uncheckedIds)
            {
                await RunAsync(services, async g =>
            {
                await g.PutAsync(new PutRequest(MutationId.Create(Guid.NewGuid().ToString()), [a.Delete()], [], [], [.. uncheckedIds], false), Token);
                return 0;
            });
            }

            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(() => DeleteAsync(b.Id));
            await DeleteAsync(a.Id);
            Assert.IsNull(await TryGetAsync(services, a.Id));
        }

        [TestMethod]
        public async Task Bug87DeletedNodeIsLeftOut()
        {
            // As when a node is deleted after its property was read from the index
            var services = CreateServices();
            var (a, b, c) = (NewUser("a"), NewUser("b"), NewUser("c"));
            await PutAsync(services, a, b, c);
            await RunStoreAsync(services, s => s.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest(
                    Guid.NewGuid().ToString(),
                    false,
                    [WriteRDFTriple.Create(new DeleteRDFTriple(TableName, new RDFTripleKey(b.Id, $"app#type#User#{b.Id}"), VersionDetailCondition.None))]),
                Token));
            var response = await RunAsync(services, g => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, ConnectionArguments.GetFirst(5), true), Token));
            Assert.AreEqual("a,c", Show(response.Connection.Edges));
        }

        [TestMethod]
        public async Task Bug88EqualsOnlyFindsEqualValues()
        {
            var services = CreateServices(2);
            var (a, b) = (NewUser("ab"), NewUser("abc"));
            await PutAsync(services, a, b);
            await PutWithoutChecksAsync(services, UserLikesUserEdge.New(a, b), UserLikesUserEdge.New(a, a) with { LikesUsername = "abc#d" });
            var response = await RunAsync(services, g => g.GetConnectionByTypePropertyNameAndValueAsync(
                new(nameof(User), Username, PropertyOperator.Equals, "ab", false, ConnectionArguments.GetFirst(5), true), Token));
            Assert.AreEqual("ab", Show(response.Connection.Edges));
            response = await RunAsync(services, g => g.GetConnectionByTypePropertyNameAndValuesAsync(
                new(nameof(User), Username, PropertyOperator.Equals, ["ab", "a"], false, ConnectionArguments.GetFirst(5), true), Token));
            Assert.AreEqual("ab", Show(response.Connection.Edges));
            var edges = await RunAsync(services, g => g.GetInToEdgeConnectionAsync(
                new(nameof(User), Likes, Nodes(a), null, new EdgeFilterArguments(nameof(UserLikesUserEdge.LikesUsername), PropertyOperator.Equals, "abc"), ConnectionArguments.GetFirst(5), true), Token));
            Assert.AreEqual(1, edges.Connection.Edges.Count);
        }

        // The edge is created after the call has found that it is not there, and before the call writes
        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task Bug149EdgeThatWasNotThereIsNotChanged(bool isDelete)
        {
            var services = CreateServices();
            var (a, b) = (NewUser("a"), NewUser("b"));
            var edge = UserLikesUserEdge.New(a, b);
            await PutAsync(services, a, b);

            var changed = edge with { LikedByUsername = "changed", UpdatedAt = edge.CreatedAt.AddSeconds(1) };
            _afterReads = [(typeof(GetRDFTriplesRequest), () => PutWithoutChecksAsync(services, edge))];
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() =>
                PutWithoutChecksAsync(services, isDelete ? changed with { DeletedAt = changed.UpdatedAt } : changed));

            Assert.IsTrue(_afterReads.IsEmpty);
            var rows = (await CurrentRowsAsync(services, a.Id)).Where(p => p.Contains($"#{nameof(UserLikesUserEdge.LikedByUsername)}#", StringComparison.Ordinal));
            Assert.AreEqual("a", string.Join(",", rows.Select(p => HasInEdgeProp.Parse(p).PropertyValue)));
        }

        // The node is found by its old name, then has another, and then has the old one again. Its row is there both times.
        [TestMethod]
        public async Task Bug150NodeIsNotFoundByAValueThatItDoesNotHave()
        {
            var services = CreateServices();
            var a = NewUser("a");
            await PutAsync(services, a);
            var other = a.Update() with { Username = "other" };
            var again = other.Update() with { Username = "a" };

            _afterReads =
            [
                (typeof(QueryRDFTriplesByPartitionAndPredicateRequest), () => PutAsync(services, other)),
                (typeof(GetRDFTriplesRequest), () => PutAsync(services, again)),
            ];
            var response = await RunAsync(services, g => g.GetConnectionByTypePropertyNameAndValueAsync(
                new(nameof(User), Username, PropertyOperator.Equals, "a", false, ConnectionArguments.GetFirst(10), true), Token));

            Assert.IsTrue(_afterReads.IsEmpty);
            var node = (User)response.Connection.Edges.Single().Node;
            Assert.AreEqual("a", node.Username);
            Assert.AreEqual(again.Version.NodeVersion, node.Version.NodeVersion);
        }

        [TestMethod]
        public async Task ChangedEdgesAreNoticed()
        {
            var services = CreateServices();
            var (a, b, c) = (NewUser("a"), NewUser("b"), NewUser("c"));
            await PutAsync(services, a, b, c);
            await PutWithoutChecksAsync(services, UserLikesUserEdge.New(a, b));

            // Based on a and c as they were before that edge
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => PutAsync(services, [UserLikesUserEdge.New(a, c)], [a, c]));
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => PutAsync(services, [a.Delete()], [a]));
            var current = (await TryGetAsync(services, a.Id))!;
            await PutAsync(services, [UserLikesUserEdge.New(a, c)], [current, c]);

            // An edge must have both its nodes
            await Assert.ThrowsExceptionAsync<GraphlessDBConcurrencyException>(() => PutWithoutChecksAsync(services, UserLikesUserEdge.New(a, NewUser("missing"))));
        }

        [TestMethod]
        [DataRow(0)]
        [DataRow(1)]
        [DataRow(2)]
        [DataRow(3)]
        [DataRow(4)]
        [DataRow(5)]
        public async Task RandomChangesGiveTheSameGraphAsAModel(int seed)
        {
#pragma warning disable CA5394 // Not used for security
            var random = new Random(seed);
            var services = CreateServices(random.Next(1, 4));
            var nodes = new Dictionary<string, User>();
            var edges = new Dictionary<(string In, string Out), UserLikesUserEdge>();
            var names = new[] { "a", "a#", "ab", "b", "", "\uff01", "\ud83d\ude00", new string('x', 101), new string('x', 102) };
            for (var step = 0; step < 60; step++)
            {
                var id = GlobalId.Get<User>($"id{step}");
                var existing = nodes.Count > 0 ? nodes.Values.OrderBy(n => n.Id, StringComparer.Ordinal).ElementAt(random.Next(nodes.Count)) : null;
                var other = nodes.Count > 0 ? nodes.Values.OrderBy(n => n.Id, StringComparer.Ordinal).ElementAt(random.Next(nodes.Count)) : null;
                var name = names[random.Next(names.Length)];
                switch (random.Next(6))
                {
                    case 0 or 1:
                        var created = NewUser(name, $"id{step}");
                        await PutAsync(services, created);
                        nodes.Add(created.Id, created);
                        break;
                    case 2 when existing != null:
                        var updated = (User)(await TryGetAsync(services, existing.Id))!;
                        await PutAsync(services, updated.Update() with { Username = name });
                        nodes[existing.Id] = existing with { Username = name };
                        break;
                    case 3 when existing != null && other != null && !edges.ContainsKey((existing.Id, other.Id)):
                        var edge = UserLikesUserEdge.New(existing, other) with { LikesUsername = name };
                        await PutWithoutChecksAsync(services, edge);
                        edges.Add((existing.Id, other.Id), edge);
                        break;
                    case 4 when edges.Count > 0:
                        var old = edges.OrderBy(e => e.Key).ElementAt(random.Next(edges.Count)).Value;
                        var remove = random.Next(2) == 0;
                        var changed = remove
                            ? old with { DeletedAt = old.CreatedAt.AddSeconds(step) }
                            : old with { LikesUsername = name, UpdatedAt = old.UpdatedAt.AddSeconds(1) };
                        await PutWithoutChecksAsync(services, changed);
                        edges.Remove((old.InId, old.OutId));
                        if (!remove)
                        {
                            edges.Add((old.InId, old.OutId), changed);
                        }

                        break;
                    case 5 when existing != null && !edges.Keys.Any(e => e.In == existing.Id || e.Out == existing.Id):
                        var deleted = (await TryGetAsync(services, existing.Id))!;
                        await PutAsync(services, [deleted.Delete()], [deleted]);
                        nodes.Remove(existing.Id);
                        break;
                    default:
                        break;
                }
            }

            foreach (var forward in new[] { true, false })
            {
                var size = random.Next(1, 4);
                var byType = await ReadPagesAsync(services, (g, page) => g.GetConnectionByTypeAsync(new(nameof(User), page, true), Token), size, forward);
                AssertSame(nodes.Keys.Order(StringComparer.Ordinal), byType.Select(n => n.Node.Id), forward);
                var byName = await ReadPagesAsync(services, (g, page) => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, page, true), Token), size, forward);
                Assert.AreEqual(Show(nodes.Values.Select(n => n.Id + n.Username)), Show(byName.Select(n => n.Node.Id + ((User)n.Node).Username)));
                foreach (var node in nodes.Values)
                {
                    foreach (var type in new[] { Likes, null })
                    {
                        var ins = await ReadEdgePagesAsync(services, (g, r) => g.GetInToEdgeConnectionAsync(r, Token), node, type, null, size, forward);
                        Assert.AreEqual(Show(edges.Keys.Where(e => e.In == node.Id).Select(e => e.Out)), Show(ins.Select(e => e.OutId)));
                        var outs = await ReadEdgePagesAsync(services, (g, r) => g.GetOutToEdgeConnectionAsync(r, Token), node, type, null, size, forward);
                        Assert.AreEqual(Show(edges.Keys.Where(e => e.Out == node.Id).Select(e => e.In)), Show(outs.Select(e => e.InId)));
                    }

                    var order = new OrderArguments(nameof(UserLikesUserEdge.LikesUsername), OrderDirection.Asc);
                    var both = await ReadEdgePagesAsync(services, (g, r) => g.GetInAndOutToEdgeConnectionAsync(r, Token), node, Likes, order, size, forward);
                    Assert.AreEqual(
                        Show(edges.Keys.Where(e => e.In == node.Id || e.Out == node.Id).Select(e => e.In + e.Out)),
                        Show(both.Select(e => e.InId + e.OutId)));
                }
            }

            // And the current rows are exactly those that the entities need
            foreach (var node in nodes.Values)
            {
                var rows = (await CurrentRowsAsync(services, node.Id)).Count(p => !p.Contains("#blob#", StringComparison.Ordinal));
                Assert.AreEqual(3 + edges.Keys.Sum(e => (e.In == node.Id ? 4 : 0) + (e.Out == node.Id ? 4 : 0)), rows);
            }
#pragma warning restore CA5394
        }

        protected static User NewUser(string username, string? id = null)
        {
            var user = User.New(username);
            return id == null ? user : user with { Id = GlobalId.Get<User>(id) };
        }

        protected static Task PutAsync(ServiceProvider services, params IEntity[] entities)
        {
            return PutAsync(services, [.. entities], []);
        }

        protected static async Task PutAsync(ServiceProvider services, ImmutableList<IEntity> entities, ImmutableList<INode> checks)
        {
            await RunAsync(services, async g =>
            {
                await g.PutAsync(new PutRequest(MutationId.Create(Guid.NewGuid().ToString()), entities, checks, [], [], false), Token);
                return 0;
            });
        }

        protected static async Task PutWithoutChecksAsync(ServiceProvider services, params IEntity[] entities)
        {
            await RunAsync(services, async g =>
            {
                await g.PutAsync(new PutRequest(MutationId.Create(Guid.NewGuid().ToString()), [.. entities], [], [], [], true), Token);
                return 0;
            });
        }

        // Each in its own scope, as the cache lasts for a scope
        protected static async Task<T> RunAsync<T>(ServiceProvider services, Func<IGraphQueryService, Task<T>> run)
        {
            await using var scope = services.CreateAsyncScope();
            return await run(scope.ServiceProvider.GetRequiredService<IGraphQueryService>());
        }

        protected ServiceProvider CreateServices(int partitionCount = 1)
        {
            var services = new ServiceCollection();
            services
                .AddGraphlessDBGraphOptions(o =>
                {
                    o.TableName = TableName;
                    o.GraphName = _graphName;
                    o.PartitionCount = partitionCount;
                })
                .AddGraphEntityTypeNativeServiceOptions(o =>
                {
                    foreach (var type in new[] { typeof(Car), typeof(Manufacturer), typeof(ManufacturerMakesCarEdge), typeof(User), typeof(UserLikesUserEdge), typeof(UserOwnsCarEdge) })
                    {
                        o.TypeMappings.Add(type.Name, type);
                    }
                })
                .AddGraphlessDBEntitySerializerOptions(o => o.JsonContext = GraphlessDBTestContext.Default)
                .AddLogging();
            ConfigureGraphDBServices(services);
            services.RemoveAll<IGraphSettingsService>().AddSingleton<IGraphSettingsService>(new SettingsService(this, partitionCount));
            services.RemoveAll<IGraphQueryablePropertyService>().AddSingleton<IGraphQueryablePropertyService>(new QueryablePropertyService(_notQueryable));
            var store = services.Last(s => s.ServiceType == typeof(IRDFTripleStore));
            services.AddScoped<IRDFTripleStore>(provider => new PausingStore(
                this,
                (IRDFTripleStore)ActivatorUtilities.CreateInstance(provider, store.ImplementationType!)));
            return services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        }

        private static Task<INode?> TryGetAsync(ServiceProvider services, string id)
        {
            return RunAsync(services, async g => (await g.TryGetNodesAsync(new TryGetNodesRequest([id], true), Token)).Nodes.Single()?.Node);
        }

        private static async Task<T> RunStoreAsync<T>(ServiceProvider services, Func<IRDFTripleStore, Task<T>> run)
        {
            await using var scope = services.CreateAsyncScope();
            return await run(scope.ServiceProvider.GetRequiredService<IRDFTripleStore>());
        }

        // The predicates stored for a node, without the history of its edges
        private async Task<ImmutableList<string>> CurrentRowsAsync(ServiceProvider services, string id)
        {
            var pageLimit = _pageLimit;
            _pageLimit = int.MaxValue;
            var response = await RunStoreAsync(services, s => s.QueryRDFTriplesAsync(
                new QueryRDFTriplesRequest(TableName, id, string.Empty, null, true, 1000, true, true), Token));
            _pageLimit = pageLimit;
            return [.. response.Items.Select(i => i.Predicate).Where(p => !p.Contains("#had", StringComparison.Ordinal))];
        }

        // Every page in turn
        private static async Task<ImmutableList<RelayEdge<INode>>> ReadPagesAsync(
            ServiceProvider services,
            Func<IGraphQueryService, ConnectionArguments, Task<GetConnectionResponse>> query,
            int pageSize,
            bool forward,
            string? cursor = null)
        {
            var nodes = ImmutableList<RelayEdge<INode>>.Empty;
            for (var pages = 0; ; pages++)
            {
                Assert.IsTrue(pages < 200, "The pages never end");
                var page = forward ? ConnectionArguments.GetFirst(pageSize, cursor) : ConnectionArguments.GetLast(pageSize, cursor);
                var connection = (await RunAsync(services, g => query(g, page))).Connection;
                nodes = nodes.AddRange(connection.Edges);
                if (!(forward ? connection.PageInfo.HasNextPage : connection.PageInfo.HasPreviousPage))
                {
                    return nodes;
                }

                Assert.AreEqual(pageSize, connection.Edges.Count, "Only the last page can be short");
                cursor = connection.PageInfo.EndCursor;
            }
        }

        private static Task<ImmutableList<EdgeKey>> ReadEdgePagesAsync(
            ServiceProvider services,
            Func<IGraphQueryService, ToEdgeQueryRequest, Task<ToEdgeQueryResponse>> query,
            User node,
            string? edgeTypeName,
            OrderArguments? order,
            int pageSize,
            bool forward)
        {
            return ReadPagesOfEdgesAsync(services, query, [node], edgeTypeName, order, pageSize, forward);
        }

        private static async Task<ImmutableList<EdgeKey>> ReadPagesOfEdgesAsync(
            ServiceProvider services,
            Func<IGraphQueryService, ToEdgeQueryRequest, Task<ToEdgeQueryResponse>> query,
            User[] nodes,
            string? edgeTypeName,
            OrderArguments? order,
            int pageSize,
            bool forward)
        {
            var edges = ImmutableList<EdgeKey>.Empty;
            string? cursor = null;
            for (var pages = 0; ; pages++)
            {
                Assert.IsTrue(pages < 200, "The pages never end");
                var page = forward ? ConnectionArguments.GetFirst(pageSize, cursor) : ConnectionArguments.GetLast(pageSize, cursor);
                var connection = (await RunAsync(services, g => query(g, new(nameof(User), edgeTypeName, Nodes(nodes), order, null, page, true)))).Connection;
                edges = edges.AddRange(connection.Edges.Select(e => e.Node));
                if (!(forward ? connection.PageInfo.HasNextPage : connection.PageInfo.HasPreviousPage))
                {
                    return edges;
                }

                Assert.AreEqual(pageSize, connection.Edges.Count, "Only the last page can be short");
                cursor = connection.PageInfo.EndCursor;
            }
        }

        private static Connection<RelayEdge<INode>, INode> Nodes(params User[] nodes)
        {
            return nodes.Select(n => new RelayEdge<INode>(CursorOf(n), n)).ToConnection();
        }

        private static string Name(ImmutableList<User> users, string id)
        {
            return users.Single(u => u.Id == id).Username;
        }

        private static string Show(IEnumerable<RelayEdge<INode>> nodes)
        {
            return string.Join(",", nodes.Select(n => ((User)n.Node).Username));
        }

        private static string Show(IEnumerable<string> values)
        {
            return string.Join(",", values.Order(StringComparer.Ordinal));
        }

        private static void AssertSame(IEnumerable<string> expected, IEnumerable<string> actual, bool forward)
        {
            Assert.AreEqual(string.Join(",", forward ? expected : expected.Reverse()), string.Join(",", actual));
        }

        private sealed class SettingsService(GraphContractTests tests, int partitionCount) : IGraphSettingsService
        {
            public GraphSettings GetGraphSettings()
            {
                return new GraphSettings(tests.TableName, tests._graphName, partitionCount, "ByPredicate", "ByObject");
            }
        }

        private sealed class QueryablePropertyService(HashSet<string> notQueryable) : IGraphQueryablePropertyService
        {
            private readonly TestGraphGraphQueryablePropertyService _inner = new();

            public bool IsQueryableProperty(string typeName, string propertyName)
            {
                return !notQueryable.Contains(propertyName) && _inner.IsQueryableProperty(typeName, propertyName);
            }
        }

        // As SortableInt64String, for a recent date
        private static string SortableDate(DateTime value)
        {
            return $"3{(char)(short.MaxValue + 17)}{value.Ticks}";
        }

        private sealed class PausingStore(GraphContractTests tests, IRDFTripleStore store) : IRDFTripleStore
        {
            private async Task<T> ThenAsync<T>(object request, Task<T> task)
            {
                var response = await task;
                var after = tests._afterReads;
                if (!after.IsEmpty && after[0].Request == request.GetType())
                {
                    tests._afterReads = [];
                    await after[0].RunAsync();
                    tests._afterReads = after.RemoveAt(0);
                }

                return response;
            }

            public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return ThenAsync(request, store.GetRDFTriplesAsync(request, cancellationToken));
            }

            public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return store.ScanRDFTriplesAsync(request, cancellationToken);
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return ThenAsync(request, store.QueryRDFTriplesAsync(request with { Limit = Math.Min(request.Limit, tests._pageLimit) }, cancellationToken));
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
            {
                return ThenAsync(request, store.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken));
            }

            public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
            {
                return store.RunHouseKeepingAsync(cancellationToken);
            }

            public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                tests._beforeWrite?.Invoke();
                return store.WriteRDFTriplesAsync(request, cancellationToken);
            }
        }

        // The cursor that a node has when it is read by its id
        private static string CursorOf(User node)
        {
            var cursor = Cursor.Create(CursorNode.Empty with { HasType = new HasTypeCursor(node.Id, "0", []) });
            return Convert.ToBase64String(JsonSerializer.SerializeToUtf8Bytes(cursor, GraphCursorJsonSerializerContext.Default.Cursor));
        }
    }
}
