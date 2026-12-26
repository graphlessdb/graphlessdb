using System;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services
{
    public interface IGraphQueryExecutionService
    {
        Task<GraphExecutionContext> GetAsync(
            ImmutableTree<string, GraphQueryNode> query,
            CancellationToken cancellationToken);

        Task PutAsync(
            PutRequest request,
            CancellationToken cancellationToken);

        Task ClearAsync(
            CancellationToken cancellationToken);

        Task MutateAsync(
            Func<Task> operation,
            CancellationToken cancellationToken);

        Task<T> MutateAsync<T>(
            Func<Task<T>> operation,
            CancellationToken cancellationToken);
    }
}
