/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */


using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
    /// <summary>
    /// Covers every case of the files that LEDGER.csv has as Tested, which make no requests.
    /// </summary>
    [TestClass]
    [UnconditionalSuppressMessage("Trimming", "IL2066", Justification = "The tests are not trimmed.")]
    public sealed class EveryCaseTests
    {
        [TestMethod]
        public void EveryServiceIsAddedAndItsOptionsAreChecked()
        {
            CollectionAssert.AreEqual(
                Show(s => s.AddScoped<IGraphDB, GraphDB>().AddGraphlessDBDomainGraph().AddGraphlessDBQuery().AddGraphlessDBInMemoryStorage()),
                Show(s => s.AddGraphlessDBWithInMemoryDB()));
            CollectionAssert.AreEqual(
                Show(s => s.AddScoped<IGraphDB, GraphDB>().AddGraphlessDBDomainGraph().AddGraphlessDBQuery().AddGraphlessDBFileBasedStorage()),
                Show(s => s.AddGraphlessDBWithFileBasedDB()));

            static string[] Show(Func<IServiceCollection, IServiceCollection> add)
            {
                var services = new ServiceCollection();
                Assert.AreSame(services, add(services));
                return [.. services.Select(s => $"{s.ServiceType} {s.ImplementationType} {s.Lifetime}")];
            }

            foreach (var (table, graph, partitions, isValid) in new[]
            {
                ("t", "g", 1, true), ("t", "g", 9, true), (" ", "g", 1, false), ("t", "", 1, false), ("t", "g", 0, false), ("t", "g", -1, false),
            })
            {
                var services = new ServiceCollection();
                Assert.AreSame(services, services.AddGraphlessDBGraphOptions(o => (o.TableName, o.GraphName, o.PartitionCount) = (table, graph, partitions)));
                using var provider = services.BuildServiceProvider();
                var options = provider.GetRequiredService<IOptions<GraphOptions>>();
                if (isValid)
                {
                    Assert.AreEqual((table, graph, partitions), (options.Value.TableName, options.Value.GraphName, options.Value.PartitionCount));
                }
                else
                {
                    Assert.ThrowsException<OptionsValidationException>(() => options.Value);
                }
            }

            var others = new ServiceCollection();
            var isCalled = false;
            Assert.AreSame(others, others.AddGraphEntityTypeNativeServiceOptions(o => o.TypeMappings.Add("User", typeof(User))));
            Assert.AreSame(others, others.AddGraphlessDBEntitySerializerOptions(o => isCalled = true));
            using var both = others.BuildServiceProvider();
            Assert.AreEqual(typeof(User), both.GetRequiredService<IOptions<GraphEntityTypeNativeServiceOptions>>().Value.TypeMappings["User"]);
            Assert.IsNotNull(both.GetRequiredService<IOptions<GraphEntitySerializationServiceOptions>>().Value);
            Assert.IsTrue(isCalled);
        }
    }
}
