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
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    /// <summary>
    /// What queries find when the index is out of date, as it can be on DynamoDB. The specification is
    /// src/Verification/tla/IndexedReads.tla, and the numbers are those in src/Verification/BUGS.md.
    /// </summary>
    [TestClass]
    public sealed class LaggingGraphTests
    {
        private const string Username = nameof(User.Username);

        private static CancellationToken Token => CancellationToken.None;

        [TestMethod]
        public async Task Bug130ConsistentQueryByTypeReturnsTheLatest()
        {
            await using var services = CreateServices(1);
            var (a, b) = (User.New("a"), User.New("b"));
            await PutAsync(services, a, b);
            await PutAsync(services, a.Update() with { Username = "a2" });

            Assert.AreEqual("a2,b", await QueryAsync(services, g => g.GetConnectionByTypeAsync(new(nameof(User), Page, true), Token)));
        }

        [TestMethod]
        public async Task Bug130ConsistentQueryByTypeLeavesOutDeletedNodes()
        {
            await using var services = CreateServices(1);
            var (a, b) = (User.New("a"), User.New("b"));
            await PutAsync(services, a, b);
            await PutAsync(services, b.Delete());

            Assert.AreEqual("a", await QueryAsync(services, g => g.GetConnectionByTypeAsync(new(nameof(User), Page, true), Token)));
        }

        [TestMethod]
        [DataRow(PropertyOperator.Equals)]
        [DataRow(PropertyOperator.StartsWith)]
        public async Task Bug131QueryByValueOnlyReturnsNodesThatHaveIt(PropertyOperator propertyOperator)
        {
            await using var services = CreateServices(1);
            var (a, b) = (User.New("a"), User.New("b"));
            await PutAsync(services, a, b);
            await PutAsync(services, a.Update() with { Username = "z" });

            Assert.AreEqual(string.Empty, await QueryAsync(services, g => g.GetConnectionByTypePropertyNameAndValueAsync(
                new(nameof(User), Username, propertyOperator, "a", false, Page, true), Token)));
        }

        // The new row has reached the index, and the old one has not yet gone
        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task Bug131NodeIsNotReturnedTwice(bool consistentRead)
        {
            await using var services = CreateServices(1, keepsOldRows: true);
            var (a, b) = (User.New("a"), User.New("b"));
            await PutAsync(services, a, b);
            await PutAsync(services, a.Update() with { Username = "z" });

            Assert.AreEqual("b,z", await QueryAsync(services, g => g.GetConnectionByTypeAndPropertyNameAsync(
                new(nameof(User), Username, false, Page, consistentRead), Token)));
        }

        // Which happens for values that an earlier version of the library stored differently, as in bug 82
        [TestMethod]
        public async Task RowThatIsStillInTheTableIsUsed()
        {
            await using var services = CreateServices(0);
            await PutWithOldRowAsync(services, User.New("a"));

            Assert.AreEqual("a", await QueryAsync(services, g => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, Page, true), Token)));
        }

        [TestMethod]
        public async Task RowThatIsStillInTheTableIsNotUsedIfTheNodeHasChanged()
        {
            // It changes after its row is read, which was when it still had it
            var a = User.New("a");
            var changes = 0;
            ServiceProvider? all = null;
            await using var services = CreateServices(0, keepsOldRows: true, async request =>
            {
                if (request.Keys.Any(k => k.Predicate.Contains("#0a#", StringComparison.Ordinal)))
                {
                    changes++;
                    await PutAsync(all!, a.Update() with { Username = "b" });
                }
            });
            all = services;
            await PutWithOldRowAsync(services, a);

            Assert.AreEqual(string.Empty, await QueryAsync(services, g => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, Page, true), Token)));
            Assert.AreEqual(1, changes);
        }

        private static async Task PutWithOldRowAsync(ServiceProvider services, User a)
        {
            await PutAsync(services, a);
            await using var scope = services.CreateAsyncScope();
            var store = scope.ServiceProvider.GetRequiredService<IRDFTripleStore>();
            var rows = await store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest("TestTable", a.Id, "app#prop#", null, true, 10, true, false), Token);
            var row = rows.Items.Single(r => r.Predicate.Contains("#a#", StringComparison.Ordinal));
            await store.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest("1", false, [
                    WriteRDFTriple.Create(new DeleteRDFTriple("TestTable", row.AsKey(), VersionDetailCondition.None)),
                    WriteRDFTriple.Create(new AddRDFTriple("TestTable", row with { Predicate = row.Predicate.Replace("#a#", "#0a#", StringComparison.Ordinal) }))]),
                Token);
        }

        // Whatever the index has, a consistent query only returns what is in the table, and misses only recent changes
        [TestMethod]
        [DataRow(1)]
        [DataRow(2)]
        [DataRow(3)]
        [DataRow(4)]
        public async Task RandomGraphsAreReadCorrectly(int seed)
        {
#pragma warning disable CA5394 // Not used for security
            var random = new Random(seed);
            var writesBehind = random.Next(1, 4);
            await using var services = CreateServices(writesBehind, keepsOldRows: seed % 2 == 0);
            var nodes = new List<(User User, int ChangedAt)>();
            for (var step = 0; step < 150; step++)
            {
                var index = random.Next(6);
                var name = $"{(char)('a' + random.Next(3))}";
                if (index >= nodes.Count)
                {
                    nodes.Add((User.New(name), step));
                    await PutAsync(services, nodes[^1].User);
                }
                else if (random.Next(4) == 0)
                {
                    await PutAsync(services, nodes[index].User.Delete());
                    nodes.RemoveAt(index);
                }
                else
                {
                    nodes[index] = (nodes[index].User.Update() with { Username = name }, step);
                    await PutAsync(services, nodes[index].User);
                }

                Check(nodes, await ReadAsync(services, g => g.GetConnectionByTypeAsync(new(nameof(User), Page, true), Token)));
                Check(nodes, await ReadAsync(services, g => g.GetConnectionByTypeAndPropertyNameAsync(new(nameof(User), Username, false, Page, true), Token)));
                Check(nodes.Where(n => n.User.Username == "b"), await ReadAsync(services, g => g.GetConnectionByTypePropertyNameAndValueAsync(
                    new(nameof(User), Username, PropertyOperator.Equals, "b", false, Page, true), Token)));

                void Check(IEnumerable<(User User, int ChangedAt)> expected, ImmutableList<User> actual)
                {
                    var versions = expected.ToDictionary(n => n.User.Id, n => n.User.Version.NodeVersion);
                    CollectionAssert.AllItemsAreUnique(actual.Select(n => n.Id).ToList(), $"Step {step}");
                    Assert.IsTrue(actual.All(n => versions.TryGetValue(n.Id, out var version) && version == n.Version.NodeVersion), $"Step {step}");
                    Assert.IsTrue(expected.Where(n => n.ChangedAt <= step - writesBehind).All(n => actual.Any(a => a.Id == n.User.Id)), $"Step {step}");
                }
            }
#pragma warning restore CA5394
        }

        private static ConnectionArguments Page => ConnectionArguments.GetFirst(10);

        private static async Task PutAsync(ServiceProvider services, params IEntity[] entities)
        {
            await using var scope = services.CreateAsyncScope();
            await scope.ServiceProvider.GetRequiredService<IGraphQueryService>().PutAsync(
                new PutRequest(MutationId.Create(Guid.NewGuid().ToString()), [.. entities], [], [], [], true), Token);
        }

        private static async Task<string> QueryAsync(ServiceProvider services, Func<IGraphQueryService, Task<GetConnectionResponse>> query)
        {
            return string.Join(",", (await ReadAsync(services, query)).Select(n => n.Username).Order(StringComparer.Ordinal));
        }

        private static async Task<ImmutableList<User>> ReadAsync(ServiceProvider services, Func<IGraphQueryService, Task<GetConnectionResponse>> query)
        {
            await using var scope = services.CreateAsyncScope();
            var response = await query(scope.ServiceProvider.GetRequiredService<IGraphQueryService>());
            return [.. response.Connection.Edges.Select(e => (User)e.Node)];
        }

        private static ServiceProvider CreateServices(int writesBehind, bool keepsOldRows = false, Func<GetRDFTriplesRequest, Task>? afterGet = null)
        {
            var services = new ServiceCollection();
            services
                .AddGraphlessDBGraphOptions(o =>
                {
                    o.TableName = "TestTable";
                    o.GraphName = "app";
                })
                .AddGraphEntityTypeNativeServiceOptions(o => o.TypeMappings.Add(nameof(User), typeof(User)))
                .AddGraphlessDBEntitySerializerOptions(o => o.JsonContext = GraphlessDBTestContext.Default)
                .AddLogging()
                .AddGraphlessDBWithInMemoryDB()
                .AddInMemoryRDFTripleStoreOptions(o => o.WritesBehind = writesBehind)
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                .AddSingleton<IGraphEventService, EmptyGraphDBEventService>();
            if (keepsOldRows)
            {
                var store = services.Last(s => s.ServiceType == typeof(IRDFTripleStore));
                services.AddScoped<IRDFTripleStore>(provider => new OldRowsStore(
                    (IRDFTripleStore)ActivatorUtilities.CreateInstance(provider, store.ImplementationType!), afterGet));
            }

            return services.BuildServiceProvider();
        }

        // Queries of the index find the rows as they were, together with those that there are now
        private sealed class OldRowsStore(IRDFTripleStore store, Func<GetRDFTriplesRequest, Task>? afterGet) : IRDFTripleStore
        {
            public async Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
                QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
            {
                var old = await store.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken);
                var scan = await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(request.TableName, null, 1000, true, false), cancellationToken);
                var rows = scan.Items.Where(r => r.Predicate.StartsWith(request.PredicateBeginsWith, StringComparison.Ordinal));
                return old with { Items = [.. old.Items.Union(rows).OrderBy(r => r.Predicate, StringComparer.Ordinal)] };
            }

            public async Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                var response = await store.GetRDFTriplesAsync(request, cancellationToken);
                await (afterGet?.Invoke(request) ?? Task.CompletedTask);
                return response;
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return store.QueryRDFTriplesAsync(request, cancellationToken);
            }

            public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return store.ScanRDFTriplesAsync(request, cancellationToken);
            }

            public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                return store.WriteRDFTriplesAsync(request, cancellationToken);
            }

            public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
            {
                return store.RunHouseKeepingAsync(cancellationToken);
            }
        }
    }
}
