using System;
using System.IO;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    [TestClass]
    public sealed class FileBasedGraphContractTests : GraphContractTests
    {
        protected override int RandomGraphCount => 20;

        private static string? s_testStoragePath;

        [ClassInitialize]
        public static void ClassInitialize(TestContext _)
        {
            s_testStoragePath = Path.Combine(Path.GetTempPath(), "GraphlessDB.Tests", Guid.NewGuid().ToString());
            Directory.CreateDirectory(s_testStoragePath);
        }

        [ClassCleanup]
        public static void ClassCleanup()
        {
            if (s_testStoragePath != null && Directory.Exists(s_testStoragePath))
            {
                try
                {
                    Directory.Delete(s_testStoragePath, true);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                }
            }
        }

        [TestCleanup]
        public void TestCleanup()
        {
            if (s_testStoragePath != null && Directory.Exists(s_testStoragePath))
            {
                var files = Directory.GetFiles(s_testStoragePath, "*", SearchOption.AllDirectories);
                foreach (var file in files)
                {
                    try
                    {
                        File.Delete(file);
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                    }
                }
            }
        }

        protected override IServiceCollection ConfigureGraphDBServices(IServiceCollection services)
        {
            if (s_testStoragePath == null)
            {
                throw new InvalidOperationException("Test storage path not initialized");
            }

            services
                .AddFileBasedRDFTripleStoreOptions(o =>
                {
                    o.StoragePath = s_testStoragePath;
                })
                .AddGraphlessDBWithFileBasedDB()
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                .AddSingleton<IGraphEventService, EmptyGraphDBEventService>();

            return services;
        }
    }
}
