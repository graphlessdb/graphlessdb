/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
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
        IOptions<GraphOptions> graphOptions,
        IInMemoryRDFEventReader rdfEventHandler,
        IOptions<InMemoryRDFTripleStoreOptions>? options = null) : IRDFTripleStore<StoreType.Data>
    {
        private readonly Threading.Lock _locker = new();
        private readonly IInMemoryRDFEventReader _rdfEventHandler = rdfEventHandler
            ?? throw new ArgumentNullException(nameof(rdfEventHandler));

        private readonly int _writesBehind = options?.Value.WritesBehind ?? 0;

        // The table after each of the latest writes, of which the last is the current one
        private volatile ImmutableList<InMemoryRDFTripleStoreTable> _tables =
            [InMemoryRDFTripleStoreTable.Create(graphOptions.Value.TableName, [])];

        public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(GetTable(request.ConsistentRead).Get(request));
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(GetTable(request.ConsistentRead).Scan(request, cancellationToken));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(GetTable(request.ConsistentRead).Query(request, cancellationToken));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            // DynamoDB cannot read this index consistently, whatever was asked for
            return Task.FromResult(GetTable(false).Query(request, cancellationToken));
        }

        public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            lock (_locker)
            {
                var tables = _tables.Add(_tables[^1].Write(request));
                _tables = tables.Count > _writesBehind + 1 ? tables.RemoveAt(0) : tables;

                // Within the lock, so that events are in the order of the writes
                request.Items.ForEach(OnWriteRDFTripleEvent);
            }

            return Task.FromResult(new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None()));
        }

        public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        private InMemoryRDFTripleStoreTable GetTable(bool consistentRead)
        {
            var tables = _tables;
            return consistentRead ? tables[^1] : tables[0];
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
