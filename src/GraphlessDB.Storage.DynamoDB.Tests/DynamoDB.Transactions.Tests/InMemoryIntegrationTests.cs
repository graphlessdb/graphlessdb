using System.Collections.Immutable;
using System.Linq;
using System.Threading.Tasks;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Verification.Tests;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    [TestClass]
    public sealed class InMemoryIntegrationTests
    {
        private const string ItemTable = "items";
        private const string TransactionTable = "transactions";
        private const string ImageTable = "images";

        [TestMethod]
        public void FindsTheIntegrationTests()
        {
            Assert.IsTrue(IntegrationTestRunner.TestNames.Count() >= 63);
        }

        [TestMethod]
        [DynamicData(nameof(IntegrationTestRunner.TestNames), typeof(IntegrationTestRunner))]
        public async Task RunAsync(string name)
        {
            var tables = new InMemoryTables(
                ImmutableDictionary<string, string>.Empty
                    .Add(ItemTable, "Id")
                    .Add(TransactionTable, TransactionAttributeName.TXID.Value)
                    .Add(ImageTable, ImageAttributeName.ImageId.Value),
                ImmutableDictionary<string, string>.Empty.Add(ItemTable, "FooAttribute"));

            await IntegrationTestRunner.RunAsync(
                name, InMemoryDynamoDB.Create(tables, _ => Task.CompletedTask), ItemTable, TransactionTable, ImageTable);
        }
    }
}
