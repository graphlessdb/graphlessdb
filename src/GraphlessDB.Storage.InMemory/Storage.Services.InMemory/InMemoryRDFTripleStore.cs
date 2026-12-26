using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Storage.Services.InMemory
{
    internal sealed class InMemoryRDFTripleStore(
        IOptions<GraphOptions> graphOptions,
        IInMemoryRDFEventReader rdfEventHandler,
        IOptions<InMemoryRDFTripleStoreOptions>? options = null) : IRDFTripleStore<StoreType.Data>
    {
        private readonly Threading.Lock _locker = new();
        private readonly IInMemoryRDFEventReader _rdfEventHandler = rdfEventHandler
            ?? throw new ArgumentNullException(nameof(rdfEventHandler));

        private readonly int _writesBehind = options?.Value.WritesBehind ?? 0;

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
            }
        }
    }
}
