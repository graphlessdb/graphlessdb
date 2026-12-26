using System;
using GraphlessDB.DynamoDB.Transactions.Internal;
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
    }
}
