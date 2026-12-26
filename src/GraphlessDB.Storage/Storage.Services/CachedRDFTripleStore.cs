using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
    public sealed class CachedRDFTripleStore(
        IRDFTripleStore<StoreType.Data> rdfTripleStoreData,
        IMemoryCache memoryCache) : IRDFTripleStore<StoreType.Cached>
    {
        private static readonly object s_everything = new();

        private readonly Lock _locker = new();

        private readonly Dictionary<object, (object State, object Source)> _reads = [];

        private readonly Dictionary<object, object> _writes = [];

        public async Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            var cacheEntriesByKey = request.ConsistentRead
                ? []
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
                cancellationToken).ConfigureAwait(false);

            for (var i = 0; i < keysWithNoCachedValue.Count; i++)
            {
                var key = keysWithNoCachedValue[i];
                Remember(key, key, new RDFTripleCacheEntry(key, dataResponse.Items[i]), states[i], Equals);
            }

            var nonCachedValuesByKey = dataResponse
                .Items
                .OfType<RDFTriple>()
                .ToImmutableDictionary(item => item.AsKey());

            return new GetRDFTriplesResponse(
                [.. request
                    .Keys
                    .Select(key => cacheEntriesByKey.TryGetValue(key, out var cached) ? cached.Value : nonCachedValuesByKey.GetValueOrDefault(key))],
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

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return QueryAsync(
                request with { ConsistentRead = false, DisableInconsistentCacheRead = false },
                s_everything,
                !request.ConsistentRead && !request.DisableInconsistentCacheRead,
                _ => rdfTripleStoreData.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken),
                (a, b) => a.HasNextPage == b.HasNextPage && a.Items.SequenceEqual(b.Items));
        }

        public async Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            await rdfTripleStoreData.RunHouseKeepingAsync(cancellationToken).ConfigureAwait(false);
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return QueryAsync(
                request with { ConsistentRead = false, DisableInconsistentCacheRead = false },
                s_everything,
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
                return await rdfTripleStoreData.WriteRDFTriplesAsync(request, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                Forget(keys);
            }
        }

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
            var response = await readAsync(state != null).ConfigureAwait(false);
            Remember(cacheKey, source, response, state, isSame);
            return response;
        }

        private object? GetState(object cacheKey, object source)
        {
            lock (_locker)
            {
                return _reads.TryGetValue(cacheKey, out var read) ? read.State : _writes.GetValueOrDefault(source);
            }
        }

        private void Remember<TValue>(object cacheKey, object source, TValue value, object? state, Func<TValue, TValue, bool> isSame)
            where TValue : class
        {
            lock (_locker)
            {
                memoryCache.TryGetValue(cacheKey, out var cached);
                if (cached is TValue cachedValue && isSame(cachedValue, value))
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
                var sources = keys.Cast<object>().Concat(keys.Select(key => key.Subject)).Append(s_everything).ToHashSet();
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
            memoryCache.TryGetValue(key, out var value);
            return value as RDFTripleCacheEntry;
        }
    }
}
