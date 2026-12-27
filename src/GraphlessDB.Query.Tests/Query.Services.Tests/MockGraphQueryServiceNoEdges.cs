using System;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class MockGraphQueryServiceNoEdges : IGraphQueryService
    {
        public Task ClearAsync(CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<TryGetNodesResponse> TryGetNodesAsync(TryGetNodesRequest request, CancellationToken cancellationToken)
        {
            return Task.FromResult(new TryGetNodesResponse([]));
        }

        public Task<TryGetVersionedNodesResponse> TryGetVersionedNodesAsync(TryGetVersionedNodesRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<TryGetEdgesResponse> TryGetEdgesAsync(TryGetEdgesRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<GetConnectionResponse> GetConnectionByTypeAsync(GetConnectionByTypeRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<GetConnectionResponse> GetConnectionByTypeAndPropertyNameAsync(GetConnectionByTypeAndPropertyNameRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValueAsync(GetConnectionByTypePropertyNameAndValueRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValuesAsync(GetConnectionByTypePropertyNameAndValuesRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<ToEdgeQueryResponse> GetInToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
        {
            var connection = new Connection<RelayEdge<EdgeKey>, EdgeKey>(
                [],
                new PageInfo(false, false, string.Empty, string.Empty));
            return Task.FromResult(new ToEdgeQueryResponse(connection));
        }

        public Task<ToEdgeQueryResponse> GetOutToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
        {
            var connection = new Connection<RelayEdge<EdgeKey>, EdgeKey>(
                [],
                new PageInfo(false, false, string.Empty, string.Empty));
            return Task.FromResult(new ToEdgeQueryResponse(connection));
        }

        public Task<ToEdgeQueryResponse> GetInAndOutToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task PutAsync(PutRequest request, CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }
    }
}
