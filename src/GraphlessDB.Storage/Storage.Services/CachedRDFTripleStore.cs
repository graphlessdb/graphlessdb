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
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
    /// <summary>
    /// Remembers what has been read in a scope. A read is never older than one before it, or than a write in the scope that
    /// had finished, whether or not that write succeeded, which src/Verification/Cache.dfy proves. Queries by partition may
    /// be older, because DynamoDB cannot read their index consistently.
    /// </summary>
    public sealed class CachedRDFTripleStore(
        IRDFTripleStore<StoreType.Data> rdfTripleStoreData,
        IMemoryCache memoryCache) : IRDFTripleStore<StoreType.Cached>
    {
        // The state of a query of everything, which any write changes
        private static readonly object Everything = new();

        private readonly Lock _locker = new();

        // What has been read, each with a state that is replaced whenever what is known about it changes, and what it was
        // read from: an item, a subject, or everything. Those that are not here have not been read since that was written.
        private readonly Dictionary<object, (object State, object Source)> _reads = [];

        // A state for each item and subject that has been written, and for everything
        private readonly Dictionary<object, object> _writes = [];

        public async Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            // Don't attempt to check for cached items if it is a ConsistentRead
            var cacheEntriesByKey = request.ConsistentRead
                ? ImmutableDictionary<RDFTripleKey, RDFTripleCacheEntry>.Empty
                : request
                    .Keys
                    .Select(TryGet)
                    .OfType<RDFTripleCacheEntry>()
                    .ToImmutableDictionary(k => k.Key);

            var keysWithNoCachedValue = request
                .Keys
                .Where(key => !cacheEntriesByKey.ContainsKey(key))
                .ToImmutableList();

            var states = keysWithNoCachedValue.Select(key => GetState(key, key)).ToImmutableList();
            var dataResponse = await rdfTripleStoreData.GetRDFTriplesAsync(
                request with
                {
                    Keys = keysWithNoCachedValue,
                    ConsistentRead = request.ConsistentRead || states.Any(state => state != null),
                },
                cancellationToken);

            for (var i = 0; i < keysWithNoCachedValue.Count; i++)
            {
                var key = keysWithNoCachedValue[i];
                Remember(key, key, new RDFTripleCacheEntry(key, dataResponse.Items[i]), states[i], Equals);
            }

            if (cacheEntriesByKey.IsEmpty)
            {
                return dataResponse;
            }

            var nonCachedValuesByKey = dataResponse
                .Items
                .OfType<RDFTriple>()
                .ToImmutableDictionary(item => item.AsKey());

            return new GetRDFTriplesResponse(
                request
                    .Keys
                    .Select(key => cacheEntriesByKey.TryGetValue(key, out var cached) ? cached.Value : nonCachedValuesByKey.GetValueOrDefault(key))
                    .ToImmutableList(),
                dataResponse.ConsumedCapacity);
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return QueryAsync(
                request with { ConsistentRead = false, DisableInconsistentCacheRead = false },
                request.Subject,
                !request.ConsistentRead && !request.DisableInconsistentCacheRead,
                hasState => rdfTripleStoreData.QueryRDFTriplesAsync(request with { ConsistentRead = request.ConsistentRead || hasState }, cancellationToken),
                (a, b) => a.HasNextPage == b.HasNextPage && a.Items.SequenceEqual(b.Items));
        }

        // These use an index, which DynamoDB cannot read consistently, so they can miss the latest writes, even in this scope
        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return QueryAsync(
                request with { ConsistentRead = false, DisableInconsistentCacheRead = false },
                Everything,
                !request.ConsistentRead && !request.DisableInconsistentCacheRead,
                _ => rdfTripleStoreData.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken),
                (a, b) => a.HasNextPage == b.HasNextPage && a.Items.SequenceEqual(b.Items));
        }

        public async Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            await rdfTripleStoreData.RunHouseKeepingAsync(cancellationToken);
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return QueryAsync(
                request with { ConsistentRead = false, DisableInconsistentCacheRead = false },
                Everything,
                !request.ConsistentRead && !request.DisableInconsistentCacheRead,
                hasState => rdfTripleStoreData.ScanRDFTriplesAsync(request with { ConsistentRead = request.ConsistentRead || hasState }, cancellationToken),
                (a, b) => a.HasNextPage == b.HasNextPage && a.Items.SequenceEqual(b.Items));
        }

        public async Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            var keys = request.Items.Select(item => item.GetTableNameAndKey().Key).ToImmutableList();
            try
            {
                return await rdfTripleStoreData.WriteRDFTriplesAsync(request, cancellationToken);
            }
            finally
            {
                // Even if it failed. It may have been made, or have failed because what is cached is out of date.
                Forget(keys);
            }
        }

        // However a response was requested, it replaces the one before, so the key is the same
        private async Task<TResponse> QueryAsync<TResponse>(
            object cacheKey,
            object source,
            bool canUseCache,
            Func<bool, Task<TResponse>> readAsync,
            Func<TResponse, TResponse, bool> isSame)
            where TResponse : class
        {
            if (canUseCache && memoryCache.TryGetValue(cacheKey, out var cached))
            {
                return (TResponse?)cached ?? throw new GraphlessDBOperationException("Response was null");
            }

            var state = GetState(cacheKey, source);
            var response = await readAsync(state != null);
            Remember(cacheKey, source, response, state, isSame);
            return response;
        }

        // Null if the scope has neither read nor written it. Otherwise it must be read consistently, because a read that is
        // not consistent could return something older.
        private object? GetState(object cacheKey, object source)
        {
            lock (_locker)
            {
                return _reads.TryGetValue(cacheKey, out var read) ? read.State : _writes.GetValueOrDefault(source);
            }
        }

        // If anything else finished since the read began, it is not known which is newer, so neither is remembered
        private void Remember<TValue>(object cacheKey, object source, TValue value, object? state, Func<TValue, TValue, bool> isSame)
            where TValue : class
        {
            lock (_locker)
            {
                if (memoryCache.TryGetValue(cacheKey, out var cached) && cached is TValue cachedValue && isSame(cachedValue, value))
                {
                    return;
                }

                if (GetState(cacheKey, source) == state)
                {
                    memoryCache.AddOrUpdate(cacheKey, value);
                }
                else
                {
                    memoryCache.TryRemove(cacheKey, out _);
                }

                _reads[cacheKey] = (new object(), source);
            }
        }

        private void Forget(ImmutableList<RDFTripleKey> keys)
        {
            lock (_locker)
            {
                var state = new object();
                var sources = keys.Cast<object>().Concat(keys.Select(key => key.Subject)).Append(Everything).ToHashSet();
                foreach (var source in sources)
                {
                    _writes[source] = state;
                    memoryCache.TryRemove(source, out _);
                }

                foreach (var cacheKey in _reads.Where(read => sources.Contains(read.Value.Source)).Select(read => read.Key).ToImmutableList())
                {
                    _reads.Remove(cacheKey);
                    memoryCache.TryRemove(cacheKey, out _);
                }
            }
        }

        private RDFTripleCacheEntry? TryGet(RDFTripleKey key)
        {
            return memoryCache.TryGetValue(key, out var value) ? value as RDFTripleCacheEntry : null;
        }
    }
}
