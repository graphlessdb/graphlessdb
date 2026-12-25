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

        public TransactionClient(InMemoryTables tables, TimeSpan? staleDuration = null, int? batchSize = null, bool quick = true)
            : this(null, tables, string.Empty, staleDuration, batchSize, quick)
        {
        }

        public TransactionClient(IAmazonDynamoDB dynamoDB, string tablePrefix)
            : this(dynamoDB, null, tablePrefix, null, null, true)
        {
        }

        private TransactionClient(
            IAmazonDynamoDB? dynamoDB, InMemoryTables? tables, string tablePrefix, TimeSpan? staleDuration, int? batchSize, bool quick)
        {
            _provider = new ServiceCollection()
                .AddDynamoDBTransactionsWithDefaultStorage()
                .Configure<AmazonDynamoDBOptions>(o =>
                {
                    o.TransactionStaleDuration = staleDuration ?? o.TransactionStaleDuration;
                    o.TransactWriteItemCountMaxValue = batchSize ?? o.TransactWriteItemCountMaxValue;
                    o.QuickTransactionsEnabled = quick;
                    o.TransactGetItemCountMaxValue = batchSize ?? o.TransactGetItemCountMaxValue;
                })
                .Configure<TransactionStoreOptions>(o => o.TransactionTableName = tablePrefix + "transactions")
                .Configure<ItemImageStoreOptions>(o => o.ItemImageTableName = tablePrefix + "images")
                .AddSingleton(dynamoDB ?? InMemoryDynamoDB.Create(tables!, r => BeforeRequest(r), (r, ex) => AfterRequest(r, ex), r => IsUnprocessed(r)))
                .BuildServiceProvider();
            _scope = _provider.CreateScope();
        }

        public Func<object, Task> BeforeRequest { get; set; } = _ => Task.CompletedTask;

        public Action<object, Exception?> AfterRequest { get; set; } = (_, _) => { };

        /// <summary>Whether to leave part of a batch for the caller to ask for again.</summary>
        public Func<object, bool> IsUnprocessed { get; set; } = _ => false;

        public IAmazonDynamoDBWithTransactions Db => _scope.ServiceProvider.GetRequiredService<IAmazonDynamoDBWithTransactions>();

        public IIsolatedGetItemService Reads(IsolationLevel isolationLevel)
        {
            return isolationLevel == IsolationLevel.Committed
                ? _scope.ServiceProvider.GetRequiredService<IIsolatedGetItemService<CommittedIsolationLevelServiceType>>()
                : _scope.ServiceProvider.GetRequiredService<IIsolatedGetItemService<UnCommittedIsolationLevelServiceType>>();
        }

        public T Part<T>()
            where T : notnull
        {
            return _scope.ServiceProvider.GetRequiredService<T>();
        }

        public ITransactionServiceEvents Events => _scope.ServiceProvider.GetRequiredService<ITransactionServiceEvents>();

        public async Task<TransactionState> StateAsync(TransactionId id, CancellationToken cancellationToken)
        {
            return (await GetAsync(id, cancellationToken)).State;
        }

        public Task<Transaction> GetAsync(TransactionId id, CancellationToken cancellationToken)
        {
            return _scope.ServiceProvider.GetRequiredService<ITransactionStore>().GetAsync(id, true, cancellationToken);
        }

        public void Dispose()
        {
            _scope.Dispose();
            _provider.Dispose();
        }
    }
}
