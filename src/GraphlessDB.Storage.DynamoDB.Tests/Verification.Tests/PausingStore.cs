using System;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;

namespace GraphlessDB.Verification.Tests
{
    internal sealed class PausingStore(IRDFTripleStore<StoreType.Data> store) : IRDFTripleStore<StoreType.Data>
    {
        public Func<Task>? AfterRead { get; set; }

        public Action? AfterWrite { get; set; }

        public Func<Task>? AfterWriteAsync { get; set; }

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
            await (AfterWriteAsync?.Invoke() ?? Task.CompletedTask);
            return response;
        }

        public async Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var response = await store.ScanRDFTriplesAsync(request, cancellationToken);
            await (AfterRead?.Invoke() ?? Task.CompletedTask);
            return response;
        }

        public async Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var response = await store.QueryRDFTriplesAsync(request, cancellationToken);
            await (AfterRead?.Invoke() ?? Task.CompletedTask);
            return response;
        }

        public async Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            var response = await store.QueryRDFTriplesByPartitionAndPredicateAsync(request, cancellationToken);
            await (AfterRead?.Invoke() ?? Task.CompletedTask);
            return response;
        }

        public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            return store.RunHouseKeepingAsync(cancellationToken);
        }
    }
}
