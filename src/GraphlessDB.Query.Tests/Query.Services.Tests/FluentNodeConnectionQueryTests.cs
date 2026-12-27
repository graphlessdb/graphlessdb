using System;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Extensions.DependencyInjection;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    [TestClass]
    public sealed class FluentNodeConnectionQueryTests
    {
        private static ServiceProvider GetServiceProvider()
        {
            var services = new ServiceCollection();

            services
                .AddGraphlessDBGraphOptions(o =>
                {
                    o.TableName = "TestTable";
                    o.GraphName = "a";
                    o.PartitionCount = 1;
                })
                .AddGraphEntityTypeNativeServiceOptions(o =>
                {
                    o.TypeMappings.Add(nameof(Car), typeof(Car));
                    o.TypeMappings.Add(nameof(Manufacturer), typeof(Manufacturer));
                    o.TypeMappings.Add(nameof(ManufacturerMakesCarEdge), typeof(ManufacturerMakesCarEdge));
                    o.TypeMappings.Add(nameof(User), typeof(User));
                    o.TypeMappings.Add(nameof(UserLikesUserEdge), typeof(UserLikesUserEdge));
                    o.TypeMappings.Add(nameof(UserOwnsCarEdge), typeof(UserOwnsCarEdge));
                })
                .AddGraphlessDBEntitySerializerOptions(o =>
                {
                    o.JsonContext = GraphlessDBTestContext.Default;
                });

            services
                .AddTestInstrumentation(Debugger.IsAttached)
                .AddGraphlessDBWithInMemoryDB()
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                .AddSingleton<IGraphNodeFilterDataLayerService, EmptyGraphNodeFilterDataLayerService>()
                .AddSingleton<IGraphEventService, EmptyGraphDBEventService>();

            return services.BuildServiceProvider(new ServiceProviderOptions { ValidateOnBuild = true, ValidateScopes = true });
        }

        [TestMethod]
        public async Task GetEntitiesAsyncReturnsImmutableListOfNodes()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var nodes = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .GetEntitiesAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(nodes);
            Assert.IsTrue(nodes.Count >= 2);
        }

        [TestMethod]
        public async Task GetAsyncWithUseConsistentReadAndConnectionArgumentsReturnsConnection()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var connection = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(connection);
            Assert.IsTrue(connection.Edges.Count >= 2);
        }

        [TestMethod]
        public async Task GetAsyncWithConnectionSizesReturnsConnection()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var connection = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .GetAsync(true, ConnectionArguments.FirstMax, 10, 10, cancellationToken);

            Assert.IsNotNull(connection);
            Assert.IsTrue(connection.Edges.Count >= 2);
        }

        [TestMethod]
        public async Task GetAsyncWithConfigureFuncReturnsConnection()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var connection = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .GetAsync(c => c.WithConsistentRead(true).WithConnectionArguments(ConnectionArguments.FirstMax), cancellationToken);

            Assert.IsNotNull(connection);
            Assert.IsTrue(connection.Edges.Count >= 1);
        }

        [TestMethod]
        public async Task FirstReturnsFluentNodeQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .First()
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
        }

        [TestMethod]
        public async Task FirstWithTagReturnsFluentNodeQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .First("myTag")
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
        }

        [TestMethod]
        public async Task SingleReturnsFluentNodeQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Clear()
                .ExecuteAsync(cancellationToken);

            var user1 = User.New("user1");
            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .Single()
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
            Assert.AreEqual(user1.Id, node.Id);
        }

        [TestMethod]
        public async Task SingleWithTagReturnsFluentNodeQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Clear()
                .ExecuteAsync(cancellationToken);

            var user1 = User.New("user1");
            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .Single("myTag")
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
            Assert.AreEqual(user1.Id, node.Id);
        }

        [TestMethod]
        public async Task FirstOrDefaultReturnsFluentNodeOrDefaultQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .FirstOrDefault()
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
        }

        [TestMethod]
        public async Task FirstOrDefaultWithTagReturnsFluentNodeOrDefaultQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .FirstOrDefault("myTag")
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
        }

        [TestMethod]
        public async Task SingleOrDefaultReturnsFluentNodeOrDefaultQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Clear()
                .ExecuteAsync(cancellationToken);

            var user1 = User.New("user1");
            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .SingleOrDefault()
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
            Assert.AreEqual(user1.Id, node.Id);
        }

        [TestMethod]
        public async Task SingleOrDefaultWithTagReturnsFluentNodeOrDefaultQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Clear()
                .ExecuteAsync(cancellationToken);

            var user1 = User.New("user1");
            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var node = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .SingleOrDefault("myTag")
                .GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
            Assert.AreEqual(user1.Id, node.Id);
        }

        [TestMethod]
        public async Task InToEdgesReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var user3 = User.New("user3");
            var edge1 = UserLikesUserEdge.New(user1, user2);
            var edge2 = UserLikesUserEdge.New(user3, user2);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, user3, edge1, edge2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user1" } } })
                .InToEdges<UserLikesUserEdge, User>()
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task InToEdgesWithConfigureReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var edge = UserLikesUserEdge.New(user1, user2);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, edge))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user1" } } })
                .InToEdges<UserLikesUserEdge, User>(opts => opts with { PageSize = 10 })
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task InToEdgesWithNullConfigureReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var edge = UserLikesUserEdge.New(user1, user2);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, edge))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user1" } } })
                .InToEdges<UserLikesUserEdge, User>(null)
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task OutToEdgesReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var user3 = User.New("user3");
            var edge1 = UserLikesUserEdge.New(user1, user2);
            var edge2 = UserLikesUserEdge.New(user3, user2);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, user3, edge1, edge2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } })
                .OutToEdges<UserLikesUserEdge, User>()
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(2, result.Edges.Count);
        }

        [TestMethod]
        public async Task OutToEdgesWithConfigureReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var edge = UserLikesUserEdge.New(user1, user2);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, edge))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } })
                .OutToEdges<UserLikesUserEdge, User>(opts => opts with { PageSize = 10 })
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task OutToEdgesWithNullConfigureReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var edge = UserLikesUserEdge.New(user1, user2);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, edge))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } })
                .OutToEdges<UserLikesUserEdge, User>(null)
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task InAndOutToEdgesReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var user3 = User.New("user3");
            var edge1 = UserLikesUserEdge.New(user2, user1);
            var edge2 = UserLikesUserEdge.New(user2, user3);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, user3, edge1, edge2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } })
                .InAndOutToEdges<UserLikesUserEdge>()
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.IsTrue(result.Edges.Count >= 1);
        }

        [TestMethod]
        public async Task InAndOutToEdgesWithConfigureReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var edge = UserLikesUserEdge.New(user2, user1);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, edge))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } })
                .InAndOutToEdges<UserLikesUserEdge>(opts => opts with { PageSize = 10 })
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task InAndOutToEdgesWithNullConfigureReturnsFluentEdgeConnectionQuery()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");
            var edge = UserLikesUserEdge.New(user2, user1);

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2, edge))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } })
                .InAndOutToEdges<UserLikesUserEdge>(null)
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
        }

        [TestMethod]
        public async Task ZipCombinesTwoNodeConnectionQueries()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var query1 = services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user1" } } });

            var query2 = services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } });

            var result = await query1
                .Zip(query2)
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.IsTrue(result.Edges.Count >= 1);
        }

        [TestMethod]
        public async Task ZipWithTagCombinesTwoNodeConnectionQueries()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var query1 = services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user1" } } });

            var query2 = services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>(opts => opts with { Filter = new UserFilter { Username = new StringFilter { Eq = "user2" } } });

            var result = await query1
                .Zip(query2, "myTag")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.IsTrue(result.Edges.Count >= 1);
        }

        [TestMethod]
        public async Task WhereAsyncFiltersNodesWithRelayNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .WhereAsync(ctx => Task.FromResult(ctx.Item.Node.Username == "user1"))
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereAsyncWithTagFiltersNodesWithRelayNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .WhereAsync(ctx => Task.FromResult(ctx.Item.Node.Username == "user1"), "myTag")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereNodeAsyncFiltersNodesWithNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .WhereNodeAsync(ctx => Task.FromResult(ctx.Item.Username == "user2"))
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user2", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereNodeAsyncWithTagFiltersNodesWithNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .WhereNodeAsync(ctx => Task.FromResult(ctx.Item.Username == "user2"), "myTag")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user2", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereFiltersNodesWithRelayNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .Where(ctx => ctx.Item.Node.Username == "user1")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereWithTagFiltersNodesWithRelayNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .Where(ctx => ctx.Item.Node.Username == "user1", "myTag")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user1", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereNodeFiltersNodesWithNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .WhereNode(ctx => ctx.Item.Username == "user2")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user2", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task WhereNodeWithTagFiltersNodesWithNodeContext()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");
            var user2 = User.New("user2");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(ImmutableList.Create<IEntity>(user1, user2))
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .WhereNode(ctx => ctx.Item.Username == "user2", "myTag")
                .GetAsync(true, ConnectionArguments.FirstMax, cancellationToken);

            Assert.IsNotNull(result);
            Assert.AreEqual(1, result.Edges.Count);
            Assert.AreEqual("user2", result.Edges[0].Node.Username);
        }

        [TestMethod]
        public async Task AnyAsyncReturnsTrueWhenNodesExist()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var user1 = User.New("user1");

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Put(user1)
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .AnyAsync(true, cancellationToken);

            Assert.IsTrue(result);
        }

        [TestMethod]
        public async Task AnyAsyncReturnsFalseWhenNoNodesExist()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();

            await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Clear()
                .ExecuteAsync(cancellationToken);

            var result = await services
                .CreateScope()
                .GraphDB()
                .Graph<TestGraph>()
                .Nodes<User>()
                .AnyAsync(true, cancellationToken);

            Assert.IsFalse(result);
        }
    }
}
