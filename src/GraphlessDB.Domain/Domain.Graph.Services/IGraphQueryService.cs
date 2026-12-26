using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Domain.Graph.Services
{
    public interface IGraphQueryService
    {
        Task ClearAsync(CancellationToken cancellationToken);

        Task<TryGetNodesResponse> TryGetNodesAsync(
            TryGetNodesRequest request,
            CancellationToken cancellationToken);

        Task<TryGetVersionedNodesResponse> TryGetVersionedNodesAsync(
            TryGetVersionedNodesRequest request,
            CancellationToken cancellationToken);

        Task<TryGetEdgesResponse> TryGetEdgesAsync(
            TryGetEdgesRequest request,
            CancellationToken cancellationToken);

        Task<GetConnectionResponse> GetConnectionByTypeAsync(
            GetConnectionByTypeRequest request,
            CancellationToken cancellationToken);

        Task<GetConnectionResponse> GetConnectionByTypeAndPropertyNameAsync(
            GetConnectionByTypeAndPropertyNameRequest request,
            CancellationToken cancellationToken);

        Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValueAsync(
            GetConnectionByTypePropertyNameAndValueRequest request,
            CancellationToken cancellationToken);

        Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValuesAsync(
            GetConnectionByTypePropertyNameAndValuesRequest request,
            CancellationToken cancellationToken);

        Task<ToEdgeQueryResponse> GetInToEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            CancellationToken cancellationToken);

        Task<ToEdgeQueryResponse> GetOutToEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            CancellationToken cancellationToken);

        Task<ToEdgeQueryResponse> GetInAndOutToEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            CancellationToken cancellationToken);

        Task PutAsync(
            PutRequest request,
            CancellationToken cancellationToken);
    }
}
