/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using GraphlessDB.Query.Services;
using Microsoft.Extensions.DependencyInjection;

namespace GraphlessDB
{
    public static class ServiceCollectionExtensions
    {
        public static IServiceCollection AddGraphlessDBQuery(
            this IServiceCollection source)
        {
            return source
                // .AddScoped<IRDFTripleStoreConsumedCapacity, InMemoryRDFTripleStoreConsumedCapacity>()
                .AddScoped<IGraphHouseKeepingService, GraphHouseKeepingService>()
                .AddScoped<IGraphQueryExecutionService, GraphQueryExecutionService>()
                .AddScoped<IGraphNodeFilterDataLayerService, EmptyGraphNodeFilterDataLayerService>()
                .AddScoped<IGraphNodeFilterService, GraphNodeFilterService>()
                .AddScoped<IGraphEdgeFilterService, GraphEdgeFilterService>()
                ;
        }


        // public static IServiceCollection AddGraphEntityTypeNativeServiceOptions(this IServiceCollection source, Action<GraphEntityTypeNativeServiceOptions> configureOptions)
        // {
        //     source
        //         .AddOptions<GraphEntityTypeNativeServiceOptions>()
        //         .Configure(configureOptions);

        //     return source;
        // }

        // public static IServiceCollection AddGraphlessDBEntitySerializerOptions(this IServiceCollection source, Action<GraphEntitySerializationServiceOptions> configureOptions)
        // {
        //     source
        //         .AddOptions<GraphEntitySerializationServiceOptions>()
        //         .Configure(configureOptions);

        //     return source;
        // }

        // public static IServiceCollection AddFileBasedRDFTripleStoreOptions(this IServiceCollection source, Action<FileBasedRDFTripleStoreOptions> configureOptions)
        // {
        //     source
        //         .AddOptions<FileBasedRDFTripleStoreOptions>()
        //         .Configure(configureOptions)
        //         .Validate(options =>
        //         {
        //             return !string.IsNullOrWhiteSpace(options.StoragePath);
        //         });

        //     return source;
        // }
    }
}
