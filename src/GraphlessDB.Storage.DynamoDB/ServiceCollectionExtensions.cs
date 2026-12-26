using System;
using GraphlessDB.DynamoDB;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.DynamoDB;
using Microsoft.Extensions.DependencyInjection;

namespace GraphlessDB
{
    public static class ServiceCollectionExtensions
    {
        public static IServiceCollection AddGraphlessDBDynamoDBStorage(
            this IServiceCollection source)
        {
            return source
                .AddScoped<IAmazonDynamoDBRDFTripleItemService, AmazonDynamoDBRDFTripleItemService>()
                .AddScoped<IRDFTripleIntegrityChecker, AmazonDynamoDBRDFTripleIntegrityChecker>()
                .AddScoped<IRDFTripleStore, RDFTripleStore>()
                .AddScoped<IRDFTripleStore<StoreType.Cached>, CachedRDFTripleStore>()
                .AddScoped<IRDFTripleStore<StoreType.Data>, AmazonDynamoDBRDFTripleStore>();
        }

        public static IServiceCollection AddAmazonDynamoDBOptions(
            this IServiceCollection source, Action<AmazonDynamoDBOptions> configureOptions)
        {
            source
                .AddOptions<AmazonDynamoDBOptions>()
                .Configure(configureOptions);

            return source;
        }

        public static IServiceCollection AddDynamoDBTransactionsCore(
            this IServiceCollection source)
        {
            return
                source
                .AddScoped<IAmazonDynamoDBWithTransactions, AmazonDynamoDBWithTransactions>()
                .AddScoped<ITransactionServiceEvents, TransactionServiceEvents>()
                .AddScoped<IIsolatedGetItemService<CommittedIsolationLevelServiceType>, CommittedIsolatedGetItemService>()
                .AddScoped<IIsolatedGetItemService<UnCommittedIsolationLevelServiceType>, UnCommittedIsolatedGetItemService>()
                .AddScoped<IRequestService, RequestService>()
                .AddScoped<IRequestRecordSerializer, RequestRecordSerializer>()
                .AddScoped<IVersionedItemStore, VersionedItemStore>()
                .AddScoped<IAmazonDynamoDBKeyService, AmazonDynamoDBKeyService>()
                .AddScoped<IFullyAppliedRequestService, InMemoryFullyAppliedRequestService>()
                .AddScoped<ITableSchemaService, TableSchemaService>();
        }

        public static IServiceCollection AddDynamoDBTransactionsWithDefaultStorage(
            this IServiceCollection source)
        {
            return source
                .AddDynamoDBTransactionsCore()
                .AddScoped<ITransactionStore, DefaultTransactionStore>()
                .AddScoped<IItemImageStore, DefaultItemImageStore>();
        }
    }
}
