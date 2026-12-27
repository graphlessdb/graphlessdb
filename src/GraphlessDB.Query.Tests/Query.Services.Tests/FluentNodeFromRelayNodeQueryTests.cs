using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Extensions.DependencyInjection;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    [TestClass]
    public sealed class FluentNodeFromRelayNodeQueryTests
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

        private static FluentNodeFromRelayNodeQuery<User> CreateQuery(IGraphQueryExecutionService service, string key)
        {
            var rootKey = "root";
            var query = ImmutableTree<string, GraphQueryNode>.Empty
                .AddNode(rootKey, new GraphQueryNode(new NodeByIdQuery(GlobalId.Get<User>("test"), false, null)));

            return new FluentNodeFromRelayNodeQuery<User>(
                service,
                query,
                key);
        }

        [TestMethod]
        public async Task GetAsyncWithBoolReturnsNode()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var scope = services.CreateScope();
            var johnsmith = User.New("johnsmith");

            await scope.GraphDB()
                .Graph<TestGraph>()
                .Put(johnsmith)
                .ExecuteAsync(cancellationToken);

            var graphQueryService = scope.ServiceProvider.GetRequiredService<IGraphQueryExecutionService>();

            var rootKey = "root";
            var query = ImmutableTree<string, GraphQueryNode>.Empty
                .AddNode(rootKey, new GraphQueryNode(new NodeByIdQuery(johnsmith.Id, false, null)));

            var queryObj = new FluentNodeFromRelayNodeQuery<User>(
                graphQueryService,
                query,
                rootKey);

            var node = await queryObj.GetAsync(true, cancellationToken);

            Assert.IsNotNull(node);
            Assert.AreEqual(johnsmith.Id, node.Id);
        }

        [TestMethod]
        public async Task GetAsyncWithConfigureFuncReturnsNode()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var johnsmith = User.New("johnsmith");

            var scope = services.CreateScope();
            await scope.GraphDB()
                .Graph<TestGraph>()
                .Put(johnsmith)
                .ExecuteAsync(cancellationToken);

            var graphQueryService = scope.ServiceProvider.GetRequiredService<IGraphQueryExecutionService>();

            var rootKey = "root";
            var query = ImmutableTree<string, GraphQueryNode>.Empty
                .AddNode(rootKey, new GraphQueryNode(new NodeByIdQuery(johnsmith.Id, false, null)));

            var queryObj = new FluentNodeFromRelayNodeQuery<User>(
                graphQueryService,
                query,
                rootKey);

            var node = await queryObj.GetAsync(q => q.WithConsistentRead(true), cancellationToken);

            Assert.IsNotNull(node);
            Assert.AreEqual(johnsmith.Id, node.Id);
        }

        [TestMethod]
        public async Task GetAsyncThrowsWhenNodeNotFound()
        {
            var cancellationTokenSource = new CancellationTokenSource(TimeSpan.FromSeconds(5), TimeProvider.System);
            var cancellationToken = Debugger.IsAttached ? CancellationToken.None : cancellationTokenSource.Token;
            var services = GetServiceProvider();
            var scope = services.CreateScope();

            var graphQueryService = scope.ServiceProvider.GetRequiredService<IGraphQueryExecutionService>();
            var query = CreateQuery(graphQueryService, "root");

            await Assert.ThrowsExceptionAsync<NodesNotFoundException>(async () =>
            {
                await query.GetAsync(true, cancellationToken);
            });
        }
    }
}
