using System;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class MockGraphQueryServiceWithEdges : IGraphQueryService
    {
        private sealed record MockNode(
            string Id,
            VersionDetail Version,
            DateTime CreatedAt,
            DateTime UpdatedAt,
            DateTime DeletedAt) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt);

        public Task ClearAsync(CancellationToken cancellationToken)
        {
            throw new NotImplementedException();
        }

        public Task<TryGetNodesResponse> TryGetNodesAsync(TryGetNodesRequest request, CancellationToken cancellationToken)
        {
            var now = TestClock.Now;
            var nodes = request.Ids
                .Select(id =>
                {
                    INode node = new MockNode(
                        id,
                        VersionDetail.New,
                        now,
                        now,
                        DateTime.MinValue);
                    return (RelayEdge<INode>?)new RelayEdge<INode>("cursor-" + id, node);
                })
                .ToImmutableList();

            return Task.FromResult(new TryGetNodesResponse(nodes));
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
            var edge = new RelayEdge<EdgeKey>("cursor", new EdgeKey("TestEdgeType", "in-id", "out-id"));
            var connection = new Connection<RelayEdge<EdgeKey>, EdgeKey>(
                [edge],
                new PageInfo(false, false, "cursor", "cursor"));
            return Task.FromResult(new ToEdgeQueryResponse(connection));
        }

        public Task<ToEdgeQueryResponse> GetOutToEdgeConnectionAsync(ToEdgeQueryRequest request, CancellationToken cancellationToken)
        {
            var edge = new RelayEdge<EdgeKey>("cursor", new EdgeKey("TestEdgeType", "in-id", "out-id"));
            var connection = new Connection<RelayEdge<EdgeKey>, EdgeKey>(
                [edge],
                new PageInfo(false, false, "cursor", "cursor"));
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
