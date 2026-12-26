using System;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Query.Services;

namespace GraphlessDB.Query
{
    public sealed record FluentEdgeOrDefaultFromRelayEdgeOrDefaultQuery<TEdge>(
        IGraphQueryExecutionService GraphQueryService,
        ImmutableTree<string, GraphQueryNode> Query,
        string Key) : IFluentQuery
        where TEdge : IEdge
    {
        public async Task<TEdge?> GetAsync(Func<ImmutableTree<string, GraphQueryNode>, ImmutableTree<string, GraphQueryNode>> configure, CancellationToken cancellationToken)
        {
            var updatedQuery = configure(Query);
            var result = await GraphQueryService.GetAsync(updatedQuery, cancellationToken).ConfigureAwait(false);
            return (TEdge?)result.GetRootResult<EdgeResult>().Edge?.Node;
        }
    }
}
