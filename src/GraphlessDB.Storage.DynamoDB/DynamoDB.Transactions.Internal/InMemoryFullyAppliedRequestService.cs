/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    public sealed class InMemoryFullyAppliedRequestService : IFullyAppliedRequestService
    {
        private readonly GraphlessDB.Threading.Lock _lock;
        private ImmutableHashSet<TransactionVersion> _cache;

        public InMemoryFullyAppliedRequestService()
        {
            _lock = new GraphlessDB.Threading.Lock();
            _cache = [];
        }

        public Task<bool> IsFullyAppliedAsync(TransactionVersion key, CancellationToken cancellationToken)
        {
            return Task.FromResult(_cache.Contains(key));
        }

        public Task SetFullyAppliedAsync(TransactionVersion key, CancellationToken cancellationToken)
        {
            lock (_lock)
            {
                _cache = _cache.Add(key);
            }

            return Task.CompletedTask;
        }
    }
}
