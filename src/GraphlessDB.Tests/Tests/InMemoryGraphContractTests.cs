using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    [TestClass]
    public sealed class InMemoryGraphContractTests : GraphContractTests
    {
        protected override IServiceCollection ConfigureGraphDBServices(IServiceCollection services)
        {
            services
                .AddGraphlessDBWithInMemoryDB()
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                .AddSingleton<IGraphEventService, EmptyGraphDBEventService>();

            return services;
        }
    }
}
