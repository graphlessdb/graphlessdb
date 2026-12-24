/**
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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Internal;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace GraphlessDB.DynamoDB.Transactions.Tests
{
    /// <summary>
    /// Runs the tests in <see cref="DynamoDBTransactionIntegrationTests"/> against any DynamoDB client.
    /// </summary>
    internal static class IntegrationTestRunner
    {
        public static IEnumerable<object[]> TestNames => typeof(DynamoDBTransactionIntegrationTests)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Where(IsTest)
            .Select(m => new object[] { m.Name });

        public static async Task RunAsync(
            string name, IAmazonDynamoDB client, string itemTable, string transactionTable, string imageTable)
        {
            using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await using var provider = new ServiceCollection()
                .AddDynamoDBTransactionsWithDefaultStorage()
                // The tests expect conflicts to be resolved at once, not after the other transaction has gone stale
                .Configure<AmazonDynamoDBOptions>(o => o.TransactionStaleDuration = TimeSpan.Zero)
                .Configure<TransactionStoreOptions>(o => o.TransactionTableName = transactionTable)
                .Configure<ItemImageStoreOptions>(o => o.ItemImageTableName = imageTable)
                .Configure<FailingAmazonDynamoDBOptions>(_ => { })
                .AddSingleton<ITestDynamoDBService>(new TestDynamoDBService(itemTable))
                .AddSingleton<IAmazonDynamoDB>(p => new FailingAmazonDynamoDB(
                    p.GetRequiredService<IOptions<FailingAmazonDynamoDBOptions>>(), client))
                .AddScoped<TestAssertService>()
                .BuildServiceProvider();

            var test = typeof(DynamoDBTransactionIntegrationTests).GetMethod(name)!;
            await (Task)test.Invoke(new DynamoDBTransactionIntegrationTests(), [provider, cancellation.Token])!;
        }

        private static bool IsTest(MethodInfo method)
        {
            return method.GetParameters().Select(p => p.ParameterType)
                .SequenceEqual([typeof(ServiceProvider), typeof(CancellationToken)]);
        }

        private sealed class TestDynamoDBService(string itemTable) : ITestDynamoDBService
        {
            public string GetTableName()
            {
                return itemTable;
            }

            public ImmutableDictionary<string, AttributeValue> NewKey()
            {
                return ImmutableDictionary<string, AttributeValue>.Empty
                    .Add("Id", new AttributeValue(Guid.NewGuid().ToString("N")));
            }
        }
    }
}
