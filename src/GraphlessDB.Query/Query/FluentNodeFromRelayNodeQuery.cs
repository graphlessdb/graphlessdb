using System;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Query.Services;
using GraphlessDB.Storage;

namespace GraphlessDB.Query
{
    public sealed record FluentNodeFromRelayNodeQuery<TNode>(
        IGraphQueryExecutionService GraphQueryService,
        ImmutableTree<string, GraphQueryNode> Query,
        string Key) : IFluentQuery
        where TNode : INode
    {
        public async Task<TNode> GetAsync(bool useConsistentRead, CancellationToken cancellationToken)
        {
            return await GetAsync(c => c.WithConsistentRead(useConsistentRead), cancellationToken).ConfigureAwait(false);
        }

        public async Task<TNode> GetAsync(Func<ImmutableTree<string, GraphQueryNode>, ImmutableTree<string, GraphQueryNode>> configure, CancellationToken cancellationToken)
        {
            var updatedQuery = configure(Query);
            var result = await GraphQueryService.GetAsync(updatedQuery, cancellationToken).ConfigureAwait(false);
            var node = result.GetRootResult<NodeResult>().Node?.Node ?? throw new GraphlessDBOperationException("Result node not found");
            return (TNode)node;
        }
    }
}
