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
using GraphlessDB.Domain.Graph;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Storage.Services.InMemory
{
    /// <summary>
    /// Behaves as the DynamoDB store does, so that code which works with one works with the other.
    /// StoreContractTests checks each store, and StoreComparison compares them.
    /// </summary>
    internal sealed class InMemoryRDFTripleStore(
        IOptions<GraphOptions> graphOptions, IInMemoryRDFEventReader rdfEventHandler) : IRDFTripleStore<StoreType.Data>
    {
        private readonly Threading.Lock _locker = new();
        private readonly IInMemoryRDFEventReader _rdfEventHandler = rdfEventHandler
            ?? throw new ArgumentNullException(nameof(rdfEventHandler));

        private volatile InMemoryRDFTripleStoreTable _table = InMemoryRDFTripleStoreTable.Create(graphOptions.Value.TableName, []);

        public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            return Task.FromResult(_table.Get(request));
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            return Task.FromResult(_table.Scan(request, cancellationToken));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            return Task.FromResult(_table.Query(request, cancellationToken));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            return Task.FromResult(_table.Query(request, cancellationToken));
        }

        public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            lock (_locker)
            {
                _table = _table.Write(request);

                // Within the lock, so that events are in the order of the writes
                request.Items.ForEach(OnWriteRDFTripleEvent);
            }

            return Task.FromResult(new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None()));
        }

        public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        private void OnWriteRDFTripleEvent(WriteRDFTriple value)
        {
            if (value.Add != null)
            {
                _rdfEventHandler.OnRDFTripleAdded(value.Add.Item);
                return;
            }

            if (value.Update != null)
            {
                _rdfEventHandler.OnRDFTripleUpdated(value.Update.Item);
                return;
            }
        }
    }
}
