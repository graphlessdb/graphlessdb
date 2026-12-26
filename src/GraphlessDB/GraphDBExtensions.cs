using System;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB
{
    public static class GraphDBExtensions
    {
        public static async Task MutateAsync(
            this IGraphDB source, Func<Task> operation, CancellationToken cancellationToken)
        {
            await source
                .QueryExecutionService
                .MutateAsync(operation, cancellationToken).ConfigureAwait(false);
        }

        public static async Task<T> MutateAsync<T>(
            this IGraphDB source, Func<Task<T>> operation, CancellationToken cancellationToken)
        {
            return await source
                .QueryExecutionService
                .MutateAsync(operation, cancellationToken).ConfigureAwait(false);
        }
    }
}
