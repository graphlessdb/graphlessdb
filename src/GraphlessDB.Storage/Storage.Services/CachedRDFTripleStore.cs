/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
    /// <summary>
    /// Remembers what has been read in a scope. Once a write in the scope has finished, items are never older than the
    /// write, whether or not it succeeded, which src/Verification/Cache.dfy proves. Queries and scans may be older,
    /// unless they are requested with ConsistentRead or DisableInconsistentCacheRead.
    /// </summary>
    public sealed class CachedRDFTripleStore(
        IRDFTripleStore<StoreType.Data> rdfTripleStoreData,
        IMemoryCache memoryCache) : IRDFTripleStore<StoreType.Cached>
    {
        private readonly Lock _locker = new();

        private long _finishedWrites;

        public async Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var finishedWrites = Interlocked.Read(ref _finishedWrites);

            // Don't attempt to check for cached items if it is a ConsistentRead
            if (request.ConsistentRead)
            {
                var response = await rdfTripleStoreData.GetRDFTriplesAsync(request, cancellationToken);

                Remember(request.Keys, response, finishedWrites);
                return response;
            }

            var cacheEntriesByKey = request
                .Keys
                .Select(TryGet)
                .Where(r => r != null)
                .OfType<RDFTripleCacheEntry>()
                .ToImmutableDictionary(k => k.Key);

            var keysWithNoCachedValue = request
                .Keys
                .Where(key => !cacheEntriesByKey.ContainsKey(key))
                .ToImmutableList();

            var dataResponse = await rdfTripleStoreData.GetRDFTriplesAsync(
                request with { Keys = keysWithNoCachedValue }, cancellationToken);

            Remember(keysWithNoCachedValue, dataResponse, finishedWrites);

            var nonCachedValuesByKey = dataResponse
                .Items
                .Where(k => k != null)
                .ToImmutableDictionary(k => k?.AsKey() ?? throw new GraphlessDBOperationException("Should not be possible"));

            return new GetRDFTriplesResponse(request
                .Keys
                .Select(k =>
                {
                    if (cacheEntriesByKey.TryGetValue(k, out var cachedValue))
                    {
                        return cachedValue.Value;
                    }

                    if (nonCachedValuesByKey.TryGetValue(k, out var value))
                    {
                        return value;
                    }

                    return null;
                })
                .ToImmutableList(),
                dataResponse.ConsumedCapacity);
        }

        public async Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            if (!request.ConsistentRead && !request.DisableInconsistentCacheRead && memoryCache.TryGetValue(ToCacheKey(request), out var response))
            {
                return (QueryRDFTriplesResponse?)response ?? throw new GraphlessDBOperationException("Response was null");
            }

            var dataResponse = await rdfTripleStoreData.QueryRDFTriplesAsync(request, cancellationToken);
            memoryCache.AddOrUpdate(ToCacheKey(request), dataResponse);
            return dataResponse;
        }

        public async Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            if (!request.ConsistentRead && !request.DisableInconsistentCacheRead && memoryCache.TryGetValue(ToCacheKey(request), out var response))
            {
                return (QueryRDFTriplesResponse?)response ?? throw new GraphlessDBOperationException("Response was null");
            }

            var dataResponse = await rdfTripleStoreData.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken);
            memoryCache.AddOrUpdate(ToCacheKey(request), dataResponse);
            return dataResponse;
        }

        public async Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            await rdfTripleStoreData.RunHouseKeepingAsync(cancellationToken);
        }

        public async Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            if (!request.ConsistentRead && !request.DisableInconsistentCacheRead && memoryCache.TryGetValue(ToCacheKey(request), out var response))
            {
                return (ScanRDFTriplesResponse?)response ?? throw new GraphlessDBOperationException("Response was null");
            }

            var dataResponse = await rdfTripleStoreData.ScanRDFTriplesAsync(request, cancellationToken);
            memoryCache.AddOrUpdate(ToCacheKey(request), dataResponse);
            return dataResponse;
        }

        public async Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var keys = request.Items.Select(item => item.GetTableNameAndKey().Key).ToImmutableList();
            try
            {
                return await rdfTripleStoreData.WriteRDFTriplesAsync(request, cancellationToken);
            }
            finally
            {
                // Even if it failed. It may have been made, or have failed because what is cached is out of date.
                lock (_locker)
                {
                    _finishedWrites++;
                    keys.ForEach(key => memoryCache.TryRemove(key, out var _));
                }
            }
        }

        // A read that began before a write finished may have the value from before it
        private void Remember(ImmutableList<RDFTripleKey> keys, GetRDFTriplesResponse response, long finishedWrites)
        {
            lock (_locker)
            {
                if (_finishedWrites == finishedWrites)
                {
                    for (var i = 0; i < keys.Count; i++)
                    {
                        memoryCache.AddOrUpdate(keys[i], new RDFTripleCacheEntry(keys[i], response.Items[i]));
                    }
                }
            }
        }

        // However a response was requested, it replaces the one before
        private static QueryRDFTriplesRequest ToCacheKey(QueryRDFTriplesRequest request)
        {
            return request with { ConsistentRead = false, DisableInconsistentCacheRead = false };
        }

        private static QueryRDFTriplesByPartitionAndPredicateRequest ToCacheKey(QueryRDFTriplesByPartitionAndPredicateRequest request)
        {
            return request with { ConsistentRead = false, DisableInconsistentCacheRead = false };
        }

        private static ScanRDFTriplesRequest ToCacheKey(ScanRDFTriplesRequest request)
        {
            return request with { ConsistentRead = false, DisableInconsistentCacheRead = false };
        }

        private RDFTripleCacheEntry? TryGet(RDFTripleKey key)
        {
            var hasValue = memoryCache.TryGetValue(key, out var value);
            if (!hasValue || value == null)
            {
                return null;
            }

            return (RDFTripleCacheEntry)value;
        }
    }
}
