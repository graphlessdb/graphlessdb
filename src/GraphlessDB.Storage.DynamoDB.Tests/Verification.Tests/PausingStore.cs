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
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Runs something between a store's response and its caller receiving it.
    /// </summary>
    internal sealed class PausingStore(IRDFTripleStore<StoreType.Data> store) : IRDFTripleStore<StoreType.Data>
    {
        public Func<Task>? AfterRead { get; set; }

        public Action? AfterWrite { get; set; }

        public async Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var response = await store.GetRDFTriplesAsync(request, cancellationToken);
            await (AfterRead?.Invoke() ?? Task.CompletedTask);
            return response;
        }

        public async Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var response = await store.WriteRDFTriplesAsync(request, cancellationToken);
            AfterWrite?.Invoke();
            return response;
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            return store.ScanRDFTriplesAsync(request, cancellationToken);
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            return store.QueryRDFTriplesAsync(request, cancellationToken);
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            return store.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken);
        }

        public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            return store.RunHouseKeepingAsync(cancellationToken);
        }
    }
}
