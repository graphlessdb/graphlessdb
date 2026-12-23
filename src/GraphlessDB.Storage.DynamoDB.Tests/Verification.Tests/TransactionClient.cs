/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.Extensions.DependencyInjection;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>One process: its own service scope and caches, over shared tables.</summary>
    internal sealed class TransactionClient : IDisposable
    {
        private readonly ServiceProvider _provider;
        private readonly IServiceScope _scope;

        public TransactionClient(InMemoryTables tables, TimeSpan? staleDuration = null)
        {
            _provider = new ServiceCollection()
                .AddDynamoDBTransactionsWithDefaultStorage()
                .Configure<AmazonDynamoDBOptions>(o => o.TransactionStaleDuration = staleDuration ?? o.TransactionStaleDuration)
                .Configure<TransactionStoreOptions>(o => o.TransactionTableName = "transactions")
                .Configure<ItemImageStoreOptions>(o => o.ItemImageTableName = "images")
                .AddSingleton<IAmazonDynamoDB>(InMemoryDynamoDB.Create(tables, r => BeforeRequest(r)))
                .BuildServiceProvider();
            _scope = _provider.CreateScope();
        }

        public Func<object, Task> BeforeRequest { get; set; } = _ => Task.CompletedTask;

        public IAmazonDynamoDBWithTransactions Db => _scope.ServiceProvider.GetRequiredService<IAmazonDynamoDBWithTransactions>();

        public IIsolatedGetItemService Reads(IsolationLevel isolationLevel)
        {
            return isolationLevel == IsolationLevel.Committed
                ? _scope.ServiceProvider.GetRequiredService<IIsolatedGetItemService<CommittedIsolationLevelServiceType>>()
                : _scope.ServiceProvider.GetRequiredService<IIsolatedGetItemService<UnCommittedIsolationLevelServiceType>>();
        }

        public ITransactionServiceEvents Events => _scope.ServiceProvider.GetRequiredService<ITransactionServiceEvents>();

        public async Task<TransactionState> StateAsync(TransactionId id, CancellationToken cancellationToken)
        {
            var store = _scope.ServiceProvider.GetRequiredService<ITransactionStore>();
            return (await store.GetAsync(id, true, cancellationToken)).State;
        }

        public void Dispose()
        {
            _scope.Dispose();
            _provider.Dispose();
        }
    }
}
