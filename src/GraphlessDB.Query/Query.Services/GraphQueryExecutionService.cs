/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Verified.QueryDecision;
using Microsoft.Extensions.Logging;
using QueryDecisions = GraphlessDB.Verified.QueryDecision.__default;

namespace GraphlessDB.Query.Services
{
    internal sealed class GraphQueryExecutionService(
        IGraphQueryService graphDataQueryService,
        IGraphNodeFilterService nodeFilterService,
        IGraphEdgeFilterService edgeFilterService,
        IGraphCursorSerializationService cursorSerializer,
        ILogger<GraphQueryExecutionService> logger,
        TimeProvider? timeProvider = null) : IGraphQueryExecutionService
    {
        private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
        private readonly Random _rnd = new();

        public async Task<GraphExecutionContext> GetAsync(
            ImmutableTree<string, GraphQueryNode> query,
            CancellationToken cancellationToken)
        {
            try
            {
                var key = query.GetRootKey();
                var result = await GetResultAsync(query, key, cancellationToken).ConfigureAwait(false);
                return new GraphExecutionContext(this, query, ImmutableDictionary<string, GraphResult>.Empty.Add(key, result));
            }
            catch (Exception ex)
            {
                logger.GraphQueryServiceError(ex);
                throw;
            }
        }

        public async Task PutAsync(PutRequest request, CancellationToken cancellationToken)
        {
            await graphDataQueryService.PutAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public async Task ClearAsync(CancellationToken cancellationToken)
        {
            await graphDataQueryService.ClearAsync(cancellationToken).ConfigureAwait(false);
        }

        private async Task<GraphResult> GetResultAsync(
            ImmutableTree<string, GraphQueryNode> query,
            string key,
            CancellationToken cancellationToken)
        {
            // The page is that of the outermost query that has one. If that is not the first query then it is for the nodes of its edges.
            var page = query.TryGetRootConnectionArgumentsKey(out var pageKey)
                ? query.GetNode(pageKey).GetConnectionArguments()
                : ConnectionArguments.FirstOne;
            var forward = page.First != null;
            var isConnection = query.GetNode(key).IsConnection();
            if (isConnection && pageKey != key)
            {
                query = query.SetNode(pageKey, query.GetNode(pageKey).WithConnectionSize(
                    (int)QueryDecisions.ReadSize(page.Count(), true, int.MaxValue)));
            }

            var start = QueryStart.After(page.CursorOrDefault());
            var sources = new QuerySources(query, this, graphDataQueryService, nodeFilterService, edgeFilterService, cursorSerializer, logger);
            if (query.GetNode(key).IsEdgeQuery())
            {
                var edges = sources.ReadEdgesAsync(key, start, forward, cancellationToken);
                if (isConnection)
                {
                    var edgePage = await ReadPageAsync(edges, page.Count(), forward).ConfigureAwait(false);
                    return new EdgeConnectionResult(null, GetCursor(edgePage.Edges.LastOrDefault()), false, HasMore(edgePage.PageInfo), edgePage);
                }

                var edge = await TryReadOneAsync(edges).ConfigureAwait(false);
                return new EdgeResult(null, GetCursor(edge), false, false, edge);
            }

            var nodes = sources.ReadNodesAsync(key, start, forward, cancellationToken);
            if (isConnection)
            {
                var nodePage = await ReadPageAsync(nodes, page.Count(), forward).ConfigureAwait(false);
                return new NodeConnectionResult(null, GetCursor(nodePage.Edges.LastOrDefault()), false, HasMore(nodePage.PageInfo), nodePage);
            }

            var node = await TryReadOneAsync(nodes).ConfigureAwait(false);
            return new NodeResult(null, GetCursor(node), false, false, node);
        }

        private static async Task<Connection<RelayEdge<T>, T>> ReadPageAsync<T>(IAsyncEnumerable<QueryBatch<T>> batches, int size, bool forward)
            where T : class
        {
            var items = ImmutableList<RelayEdge<T>>.Empty;
            await using var enumerator = batches.ConfigureAwait(false).GetAsyncEnumerator();
            _IPageStep step;
            do
            {
                var isEnded = !await enumerator.MoveNextAsync();
                items = isEnded ? items : items.AddRange(enumerator.Current.Items);
                step = QueryDecisions.NextPageStep(items.Count, size, !isEnded && enumerator.Current.IsMoreKnown, isEnded);
            }
            while (step.is_ReadOn);

            items = [.. items.Take(size)];
            return new Connection<RelayEdge<T>, T>(
                items,
                new PageInfo(
                    forward && step.dtor_hasMore,
                    !forward && step.dtor_hasMore,
                    items.TryGetStartCursor() ?? string.Empty,
                    items.TryGetEndCursor() ?? string.Empty));
        }

        private static async Task<RelayEdge<T>?> TryReadOneAsync<T>(IAsyncEnumerable<QueryBatch<T>> batches)
        {
            await foreach (var batch in batches.ConfigureAwait(false))
            {
                if (!batch.Items.IsEmpty)
                {
                    return batch.Items[0];
                }
            }

            return null;
        }

        private string GetCursor<T>(RelayEdge<T>? item)
        {
            return item?.Cursor ?? cursorSerializer.Serialize(Cursor.Create(CursorNode.CreateEndOfData()));
        }

        private static bool HasMore(PageInfo pageInfo)
        {
            return pageInfo.HasNextPage || pageInfo.HasPreviousPage;
        }

        public async Task MutateAsync(
            Func<Task> operation,
            CancellationToken cancellationToken)
        {
            await MutateAsync(async () =>
            {
                await operation().ConfigureAwait(false);
                return true;
            }, cancellationToken).ConfigureAwait(false);
        }

        public async Task<T> MutateAsync<T>(
            Func<Task<T>> operation,
            CancellationToken cancellationToken)
        {
            var started = _time.GetTimestamp();
            var maxRetryDuration = TimeSpan.FromMinutes(1d);

            // NOTE: Increased this value to account for dynamo stream events where only parts of the data have been updated
            var retryInterval = TimeSpan.FromSeconds(0.2d);
            Exception? lastException = null;
            while (true)
            {
                var elapsed = Debugger.IsAttached ? TimeSpan.Zero : _time.GetElapsedTime(started);
                var step = QueryDecisions.NextMutationStep(
                    cancellationToken.IsCancellationRequested, lastException != null, elapsed.Ticks, maxRetryDuration.Ticks);
                if (step.is_ThrowLastError)
                {
                    throw lastException!;
                }

                if (step.is_ThrowCancelled)
                {
                    throw new OperationCanceledException(cancellationToken);
                }

                if (step.is_ThrowTimeout)
                {
                    throw new TimeoutException("Exceeded maximum allowed time to execute graph mutation operation");
                }

                try
                {
                    return await operation().ConfigureAwait(false);
                }
                catch (GraphlessDBThroughputExceededException ex)
                {
                    logger.ProvisionedThroughputExceededExceptionCaughtWillRetry(retryInterval.TotalSeconds);
                    // Wait and retry
                    lastException = ex;
                    await Task.Delay(retryInterval, _time, cancellationToken).ConfigureAwait(false);
                    retryInterval *= _rnd.NextDouble() + 0.75d;
                }
                catch (GraphlessDBConcurrencyException ex)
                {
                    logger.GraphConcurrencyExceptionCaughtWillRetry(retryInterval.TotalSeconds);
                    // Wait and retry
                    lastException = ex;
                    await Task.Delay(retryInterval, _time, cancellationToken).ConfigureAwait(false);
                    retryInterval *= _rnd.NextDouble() + 0.75d;
                }
                catch (HttpRequestException ex)
                {
                    logger.HttpRequestExceptionCaughtWillRetry(retryInterval.TotalSeconds);
                    // Wait and retry
                    lastException = ex;
                    await Task.Delay(retryInterval, _time, cancellationToken).ConfigureAwait(false);
                    retryInterval *= _rnd.NextDouble() + 0.75d;
                }
                // NOTE This can occur when you search for nodes which have not been fully commited as a transaction
                // Currently this is too expansive and can cause many retries
                // catch (InvalidOperationException ex)
                // {
                //     _logger.LogWarning("InvalidOperationException caught, will retry. RetryIntervalSeconds = {RetryIntervalSeconds}", retryInterval.TotalSeconds);
                //     // Wait and retry
                //     lastException = ex;
                //     await Task.Delay(retryInterval, cancellationToken);
                //     retryInterval *= 1.5d;
                // }
            }
        }
    }
}
