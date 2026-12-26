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
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Verified.QueryDecision;
using Microsoft.Extensions.Logging;
using QueryDecisions = GraphlessDB.Verified.QueryDecision.__default;

namespace GraphlessDB.Query.Services
{
    /// <summary>
    /// Reads the items of any part of a query, a batch at a time and only as far as they are asked for.
    ///
    /// Each kind of query is a list of items that is made from the lists of its children. src/Verification/Queries.dfy says
    /// which list, and proves that reading it in pages, from cursors and in batches of any size gives the same items.
    ///
    /// The cursor of an item is all that is needed to go on from it:
    /// - nodes: the row of the node
    /// - edges of nodes: the row of the edge, and below it the cursor of the node
    /// - nodes of edges: the cursor of the edge. If both ends are wanted, which of them it is, and below that the edge's cursor
    /// - where: a marker, and below it the cursor of the item
    /// - first, single, and the node of a single edge: the cursor of the item that it comes from
    /// - zip: which side the item is from, and below it the last item read from each side
    /// </summary>
    internal sealed class QuerySources(
        ImmutableTree<string, GraphQueryNode> query,
        IGraphQueryExecutionService executionService,
        IGraphQueryService graphQueryService,
        IGraphNodeFilterService nodeFilterService,
        IGraphEdgeFilterService edgeFilterService,
        IGraphCursorSerializationService cursorSerializer,
        ILogger logger)
    {
        public IAsyncEnumerable<QueryBatch<INode>> ReadNodesAsync(string key, QueryStart start, bool forward, CancellationToken cancellationToken)
        {
            return query.GetNode(key).Query switch
            {
                NodeByIdQuery q => ReadOneAsync(start, async () => await graphQueryService.GetNodeAsync(q.Id, q.ConsistentRead, cancellationToken).ConfigureAwait(false)),
                NodeByNodeQuery q => ReadOneAsync(start, async () => await graphQueryService.GetNodeAsync(q.Node.Id, q.ConsistentRead, cancellationToken).ConfigureAwait(false)),
                NodeOrDefaultByIdQuery q => ReadOneAsync(start, () => graphQueryService.TryGetNodeAsync(q.Id, q.ConsistentRead, cancellationToken)),
                NodeVersionByIdQuery q => ReadOneAsync(start, async () => await graphQueryService.GetVersionedNodeAsync(new VersionedNodeKey(q.Id, q.Version), q.ConsistentRead, cancellationToken).ConfigureAwait(false)),
                FirstNodeQuery or FirstOrDefaultNodeQuery => FirstAsync(ReadNodesAsync(Child(key), start, IsChildForward(key, forward), cancellationToken)),
                SingleNodeQuery or SingleOrDefaultNodeQuery => SingleAsync(ReadNodesAsync(Child(key), start, IsChildForward(key, forward), cancellationToken), "Result contained more than a single node"),
                NodeConnectionQuery q => ReadNodeConnectionAsync(q, WithPageCursor(start, q.Page, forward), forward, cancellationToken),
                InFromEdgeQuery q => ReadNodesOfEdgesAsync(key, [e => e.InId], null, q.ConsistentRead, start, IsChildForward(key, forward), cancellationToken),
                OutFromEdgeQuery q => ReadNodesOfEdgesAsync(key, [e => e.OutId], null, q.ConsistentRead, start, IsChildForward(key, forward), cancellationToken),
                InFromEdgeConnectionQuery q => ReadNodesOfEdgesAsync(key, [e => e.InId], q.Filter, q.ConsistentRead, start, forward, cancellationToken),
                OutFromEdgeConnectionQuery q => ReadNodesOfEdgesAsync(key, [e => e.OutId], q.Filter, q.ConsistentRead, start, forward, cancellationToken),
                InAndOutFromEdgeConnectionQuery q => ReadNodesOfEdgesAsync(key, [e => e.InId, e => e.OutId], q.Filter, q.ConsistentRead, start, forward, cancellationToken),
                ZipNodeConnectionQuery q => ReadZipAsync(key, WithPageCursor(start, q.Page, forward), forward, cancellationToken),
                WhereNodeConnectionQuery q => WhereAsync(
                    WithPageCursor(start, q.Page, forward),
                    childStart => ReadNodesAsync(Child(key), childStart, forward, cancellationToken),
                    item => q.Predicate(new WhereRelayNodeContext<IGraph, INode>(
                        new FluentGraphQuery<IGraph>(executionService, ImmutableTree<string, GraphQueryNode>.Empty, string.Empty),
                        new FluentNodeQuery<IGraph, INode>(executionService, ImmutableTree<string, GraphQueryNode>.Empty, string.Empty),
                        item,
                        q.ConsistentRead,
                        cancellationToken))),
                var q => throw new NotSupportedException($"Query type '{q.GetType().Name}' does not give nodes"),
            };
        }

        public IAsyncEnumerable<QueryBatch<IEdge>> ReadEdgesAsync(string key, QueryStart start, bool forward, CancellationToken cancellationToken)
        {
            return query.GetNode(key).Query switch
            {
                EdgeByIdQuery q => ReadOneAsync(start, async () => await graphQueryService.GetEdgeAsync(new EdgeKey(q.EdgeTypeName, q.InId, q.OutId), q.ConsistentRead, cancellationToken).ConfigureAwait(false)),
                EdgeOrDefaultByIdQuery q => ReadOneAsync(start, () => graphQueryService.TryGetEdgeAsync(new EdgeKey(q.EdgeTypeName, q.InId, q.OutId), q.ConsistentRead, cancellationToken)),
                FirstEdgeQuery or FirstOrDefaultEdgeQuery => FirstAsync(ReadEdgesAsync(Child(key), start, IsChildForward(key, forward), cancellationToken)),
                SingleEdgeQuery or SingleOrDefaultEdgeQuery => SingleAsync(ReadEdgesAsync(Child(key), start, IsChildForward(key, forward), cancellationToken), "Result contained more than a single edge"),
                ToEdgeConnectionQuery q => ReadEdgesOfNodesAsync(key, q, WithPageCursor(start, q.Page, forward), forward, cancellationToken),
                WhereEdgeConnectionQuery q => WhereAsync(
                    WithPageCursor(start, q.Page, forward),
                    childStart => ReadEdgesAsync(Child(key), childStart, forward, cancellationToken),
                    item => q.Predicate(new WhereRelayEdgeContext<IGraph, IEdge, INode, INode>(
                        new FluentGraphQuery<IGraph>(executionService, ImmutableTree<string, GraphQueryNode>.Empty, string.Empty),
                        new FluentEdgeQuery<IGraph, IEdge, INode, INode>(executionService, ImmutableTree<string, GraphQueryNode>.Empty, string.Empty),
                        item,
                        q.ConsistentRead,
                        cancellationToken))),
                var q => throw new NotSupportedException($"Query type '{q.GetType().Name}' does not give edges"),
            };
        }

        private string Child(string key)
        {
            return query.GetSingleChildNodeKey(key);
        }

        // Only a page is read backward, so "first" is the last item only if there is no other connection above it
        private bool IsChildForward(string key, bool forward)
        {
            return forward || (query.TryGetParentKey(key, out var parentKey) && query.GetNode(parentKey!).IsConnection());
        }

        private static QueryStart WithPageCursor(QueryStart start, ConnectionArguments page, bool forward)
        {
            if (page.Last != null && forward)
            {
                throw new NotSupportedException("Only the outermost connection can be read backward");
            }

            if (start.Cursor != null || page.CursorOrDefault() == null)
            {
                return start;
            }

            return page.Last == null && !forward
                ? throw new NotSupportedException("Only the outermost connection can have a cursor when reading backward")
                : QueryStart.After(page.CursorOrDefault());
        }

        private static async IAsyncEnumerable<QueryBatch<T>> ReadOneAsync<T>(QueryStart start, Func<Task<RelayEdge<T>?>> readAsync)
        {
            // There is nothing after a single item
            if ((start.Cursor == null || start.IsAt) && await readAsync().ConfigureAwait(false) is { } item)
            {
                yield return new QueryBatch<T>([item]);
            }
        }

        private static async IAsyncEnumerable<QueryBatch<T>> FirstAsync<T>(IAsyncEnumerable<QueryBatch<T>> batches)
        {
            await foreach (var batch in batches.ConfigureAwait(false))
            {
                if (!batch.Items.IsEmpty)
                {
                    yield return new QueryBatch<T>([batch.Items[0]]);
                    yield break;
                }
            }
        }

        private static async IAsyncEnumerable<QueryBatch<T>> SingleAsync<T>(IAsyncEnumerable<QueryBatch<T>> batches, string tooManyMessage)
        {
            var items = ImmutableList<RelayEdge<T>>.Empty;
            await using var enumerator = batches.ConfigureAwait(false).GetAsyncEnumerator();
            _ISingleStep step;
            do
            {
                var isEnded = !await enumerator.MoveNextAsync();
                items = isEnded ? items : items.AddRange(enumerator.Current.Items);
                step = QueryDecisions.NextSingleStep(items.Count, isEnded);
            }
            while (step.is_ReadSingleOn);

            if (step.is_FoundTooMany)
            {
                throw new GraphlessDBOperationException(tooManyMessage);
            }

            yield return new QueryBatch<T>(items);
        }

        private async IAsyncEnumerable<QueryBatch<INode>> ReadNodeConnectionAsync(
            NodeConnectionQuery connectionQuery,
            QueryStart start,
            bool forward,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            if (start is { IsAt: true, Cursor: { } nodeCursor })
            {
                // It may have been deleted since
                var node = await graphQueryService.TryGetNodeAsync(GetNodeId(Deserialize(nodeCursor)), connectionQuery.ConsistentRead, cancellationToken).ConfigureAwait(false);
                if (node != null)
                {
                    yield return new QueryBatch<INode>([new RelayEdge<INode>(nodeCursor, node.Node)]);
                }
            }

            var isFiltered = nodeFilterService.IsPostFilteringRequired(connectionQuery.Filter);
            var size = isFiltered ? connectionQuery.PreFilteredPageSize : connectionQuery.Page.Count();
            var cursor = start.Cursor;
            bool hasMore;
            do
            {
                cancellationToken.ThrowIfCancellationRequested();
                var connection = await ReadPageAsync(connectionQuery, ToPage(size, cursor, forward), cancellationToken).ConfigureAwait(false);
                var nodes = await FilterAsync(connection.Edges, connectionQuery.Filter, connectionQuery.ConsistentRead, cancellationToken).ConfigureAwait(false);
                hasMore = HasMore(connection.PageInfo, forward);
                cursor = connection.PageInfo.EndCursor;
                yield return new QueryBatch<INode>(nodes, QueryDecisions.IsMoreKnown(hasMore, isFiltered));
            }
            while (hasMore);
        }

        private async Task<Connection<RelayEdge<INode>, INode>> ReadPageAsync(NodeConnectionQuery q, ConnectionArguments page, CancellationToken cancellationToken)
        {
            var pushdown = nodeFilterService.TryGetNodePushdownQueryData(q.Type, q.Filter, q.Order, cancellationToken);
            if (pushdown == null)
            {
                return (await graphQueryService.GetConnectionByTypeAsync(new GetConnectionByTypeRequest(q.Type, page, q.ConsistentRead), cancellationToken).ConfigureAwait(false)).Connection;
            }

            var (name, isDescending) = (pushdown.Order.PropertyName, pushdown.Order.Direction == OrderDirection.Desc);
            var response = pushdown.Filter switch
            {
                { PropertyValues: [var value], PropertyOperator: var propertyOperator } => await graphQueryService.GetConnectionByTypePropertyNameAndValueAsync(
                    new GetConnectionByTypePropertyNameAndValueRequest(q.Type, name, propertyOperator, value, isDescending, page, q.ConsistentRead), cancellationToken).ConfigureAwait(false),
                { PropertyValues: { IsEmpty: false } values, PropertyOperator: var propertyOperator } => await graphQueryService.GetConnectionByTypePropertyNameAndValuesAsync(
                    new GetConnectionByTypePropertyNameAndValuesRequest(q.Type, name, propertyOperator, values, isDescending, page, q.ConsistentRead), cancellationToken).ConfigureAwait(false),
                _ => await graphQueryService.GetConnectionByTypeAndPropertyNameAsync(
                    new GetConnectionByTypeAndPropertyNameRequest(q.Type, name, isDescending, page, q.ConsistentRead), cancellationToken).ConfigureAwait(false),
            };

            return response.Connection;
        }

        private async IAsyncEnumerable<QueryBatch<IEdge>> ReadEdgesOfNodesAsync(
            string key,
            ToEdgeConnectionQuery edgesQuery,
            QueryStart start,
            bool forward,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var startNode = (Id: (string?)null, Start: QueryStart.Beginning);
            if (start.Cursor != null)
            {
                var cursor = Deserialize(start.Cursor);
                var (nodeId, edgeKey) = GetEdgeOfCursor(cursor.GetRootNode());
                startNode = (nodeId, QueryStart.At(Serialize(GetChildCursor(cursor))));
                if (start.IsAt)
                {
                    // It may have been deleted since
                    var edge = await graphQueryService.TryGetEdgeAsync(edgeKey, edgesQuery.ConsistentRead, cancellationToken).ConfigureAwait(false);
                    if (edge != null)
                    {
                        yield return new QueryBatch<IEdge>([new RelayEdge<IEdge>(start.Cursor, edge.Node)]);
                    }
                }
            }

            var isFiltered = edgeFilterService.IsPostFilteringRequired(edgesQuery.Filter);
            var pushdown = edgeFilterService.TryGetEdgePushdownQueryData(edgesQuery.EdgeTypeName, edgesQuery.Filter, edgesQuery.Order);
            var size = isFiltered ? edgesQuery.PreFilteredPageSize : edgesQuery.Page.Count();
            var (nodeTypeName, readKeysAsync) = GetEdgeReader(edgesQuery);
            var isFirst = true;
            await foreach (var nodes in ReadNodesAsync(Child(key), startNode.Start, forward, cancellationToken).ConfigureAwait(false))
            {
                if (nodes.Items.IsEmpty)
                {
                    continue;
                }

                // The first node is the one that the cursor's edge is from, unless it has been deleted
                var after = isFirst && nodes.Items[0].Node.Id == startNode.Id ? start.Cursor : null;
                isFirst = false;
                bool hasMore;
                do
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var response = await readKeysAsync(new ToEdgeQueryRequest(
                        nodeTypeName,
                        edgesQuery.EdgeTypeName,
                        nodes.Items.ToConnection(),
                        pushdown?.Order,
                        pushdown?.Filter,
                        ToPage(size, after, forward),
                        edgesQuery.ConsistentRead), cancellationToken).ConfigureAwait(false);
                    var edges = await ReadEdgesAsync(response.Connection.Edges, edgesQuery, cancellationToken).ConfigureAwait(false);
                    hasMore = HasMore(response.Connection.PageInfo, forward);
                    after = response.Connection.PageInfo.EndCursor;
                    yield return new QueryBatch<IEdge>(edges, QueryDecisions.IsMoreKnown(hasMore, isFiltered));
                }
                while (hasMore);
            }
        }

        // The type of the nodes that the edges are from, and how to read their keys
        private (string NodeTypeName, Func<ToEdgeQueryRequest, CancellationToken, Task<ToEdgeQueryResponse>> ReadAsync) GetEdgeReader(ToEdgeConnectionQuery q)
        {
            return q switch
            {
                InToEdgeConnectionQuery inQuery => (inQuery.NodeInTypeName, graphQueryService.GetInToEdgeConnectionAsync),
                InToAllEdgeConnectionQuery inQuery => (inQuery.NodeInTypeName, graphQueryService.GetInToEdgeConnectionAsync),
                OutToEdgeConnectionQuery outQuery => (outQuery.NodeOutTypeName, graphQueryService.GetOutToEdgeConnectionAsync),
                OutToAllEdgeConnectionQuery outQuery => (outQuery.NodeOutTypeName, graphQueryService.GetOutToEdgeConnectionAsync),
                InAndOutToEdgeConnectionQuery inAndOutQuery => (inAndOutQuery.NodeInAndOutTypeName, graphQueryService.GetInAndOutToEdgeConnectionAsync),
                _ => throw new NotSupportedException($"Query type '{q.GetType().Name}' is not supported"),
            };
        }

        private async Task<ImmutableList<RelayEdge<IEdge>>> ReadEdgesAsync(
            ImmutableList<RelayEdge<EdgeKey>> keys,
            ToEdgeConnectionQuery q,
            CancellationToken cancellationToken)
        {
            if (keys.IsEmpty)
            {
                return [];
            }

            var response = await graphQueryService.TryGetEdgesAsync(
                new TryGetEdgesRequest([.. keys.Select(e => e.Node)], q.ConsistentRead), cancellationToken).ConfigureAwait(false);

            // An edge may have been deleted since its key was read, so it is left out
            var edges = response
                .Edges
                .Zip(keys)
                .Where(e => e.First != null)
                .Select(e => new RelayEdge<IEdge>(e.Second.Cursor, e.First!.Node))
                .ToImmutableList();

            return await WhereAsync(edges, edge => edgeFilterService.IsFilterMatchAsync(edge.Node, q.Filter, q.ConsistentRead, cancellationToken)).ConfigureAwait(false);
        }

        private async IAsyncEnumerable<QueryBatch<INode>> ReadNodesOfEdgesAsync(
            string key,
            ImmutableList<Func<IEdge, string>> targets,
            INodeFilter? filter,
            bool consistentRead,
            QueryStart start,
            bool forward,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var childStart = start;
            var cursorTarget = 0;
            if (start.Cursor != null && targets.Count > 1)
            {
                // Cursors without an index are from before there was one, when both ends of the edge had been read
                var cursor = Deserialize(start.Cursor);
                var index = cursor.GetRootNode().Indexed?.Index;
                cursorTarget = index ?? (targets.Count - 1);
                childStart = new QueryStart(
                    index != null ? Serialize(GetChildCursor(cursor)) : start.Cursor,
                    QueryDecisions.IsEdgeReadAgain(cursorTarget, targets.Count, forward, start.IsAt));
            }

            var seenIds = new HashSet<string>();
            await foreach (var batch in ReadEdgesAsync(Child(key), childStart, forward, cancellationToken).ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();
                var ends = batch
                    .Items
                    .SelectMany(edge => targets
                        .Select((getId, index) => (Id: getId(edge.Node), Index: index, Edge: edge))
                        .Where(end => targets.Count == 1
                            || edge.Cursor != childStart.Cursor
                            || !QueryDecisions.IsTargetPassed(end.Index, cursorTarget, forward, start.IsAt))
                        .OrderBy(end => forward ? end.Index : -end.Index))
                    .Where(end => seenIds.Add(end.Id))
                    .ToImmutableList();
                if (ends.IsEmpty)
                {
                    continue;
                }

                var response = await graphQueryService.TryGetNodesAsync(
                    new TryGetNodesRequest([.. ends.Select(end => end.Id)], consistentRead), cancellationToken).ConfigureAwait(false);
                foreach (var (_, end) in response.Nodes.Zip(ends).Where(n => n.First == null))
                {
                    logger.DanglingEdgeDetected(end.Edge.Node.ToKey());
                }

                var nodes = response
                    .Nodes
                    .Zip(ends)
                    .Where(n => n.First != null)
                    .Select(n => new RelayEdge<INode>(
                        targets.Count == 1 ? n.Second.Edge.Cursor : AddIndex(n.Second.Edge.Cursor, n.Second.Index),
                        n.First!.Node))
                    .ToImmutableList();

                yield return new QueryBatch<INode>(await FilterAsync(nodes, filter, consistentRead, cancellationToken).ConfigureAwait(false));
            }
        }

        private async IAsyncEnumerable<QueryBatch<T>> WhereAsync<T>(
            QueryStart start,
            Func<QueryStart, IAsyncEnumerable<QueryBatch<T>>> read,
            Func<RelayEdge<T>, Task<bool>> isMatchAsync)
        {
            var childStart = start.Cursor == null
                ? start
                : start with { Cursor = Serialize(GetChildCursor(Deserialize(start.Cursor))) };

            await foreach (var batch in read(childStart).ConfigureAwait(false))
            {
                var items = await WhereAsync(batch.Items, isMatchAsync).ConfigureAwait(false);
                yield return new QueryBatch<T>(
                    [.. items.Select(item => new RelayEdge<T>(
                        Serialize(Deserialize(item.Cursor).AddAsParentToRoot(CursorNode.CreateEndOfData())), item.Node))],
                    QueryDecisions.IsMoreKnown(batch.IsMoreKnown, true));
            }
        }

        [SuppressMessage("Roslynator", "RCS1227", Justification = "This is private, and what it returns is always read straight away.")]
        private async IAsyncEnumerable<QueryBatch<INode>> ReadZipAsync(
            string key,
            QueryStart start,
            bool forward,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            if (!forward)
            {
                throw new NotSupportedException("A zip cannot be read backward");
            }

            var keys = query.GetChildNodeKeys(key);
            if (keys.Count != 2)
            {
                throw new NotSupportedException("A zip has two sides");
            }

            var (turn, starts) = GetZipStarts(start);
            var sides = keys.Zip(starts).Select(s => new ZipReader(ReadNodesAsync(s.First, s.Second, true, cancellationToken), s.Second.Cursor)).ToImmutableList();
            try
            {
                var seenIds = new HashSet<string>();
                var items = ImmutableList.CreateBuilder<RelayEdge<INode>>();
                while (true)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var step = QueryDecisions.NextZipStep(turn, sides[0].State, sides[1].State);
                    if (step.is_TakeFrom)
                    {
                        var side = (int)step.dtor_side;
                        var node = sides[side].Take();
                        if (seenIds.Add(node.Id))
                        {
                            items.Add(new RelayEdge<INode>(GetZipCursor(side, sides), node));
                        }

                        turn = (int)QueryDecisions.OtherSide(side);
                        continue;
                    }

                    yield return new QueryBatch<INode>(items.ToImmutable());
                    items.Clear();
                    if (step.is_ZipDone)
                    {
                        yield break;
                    }

                    await Task.WhenAll(sides.Select(s => s.FillAsync())).ConfigureAwait(false);
                }
            }
            finally
            {
                foreach (var side in sides)
                {
                    await side.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        private (int Turn, ImmutableList<QueryStart> Starts) GetZipStarts(QueryStart start)
        {
            if (start.Cursor == null)
            {
                return (0, [start, start]);
            }

            var cursor = Deserialize(start.Cursor);
            var side = cursor.GetRootNode().Indexed?.Index ?? throw NotForThisQuery();
            var children = cursor.GetSubTrees(cursor.GetRootKey());
            if (side is not (0 or 1) || children.Count <= side || children.Count > 2)
            {
                throw NotForThisQuery();
            }

            // A side that nothing was read from is marked, or left out if it is the last
            QueryStart GetStart(int i)
            {
                return i >= children.Count || IsMarker(children[i])
                    ? QueryStart.Beginning
                    : new QueryStart(Serialize(children[i]), i == side && start.IsAt);
            }

            return (start.IsAt ? side : (int)QueryDecisions.OtherSide(side), [GetStart(0), GetStart(1)]);
        }

        private string GetZipCursor(int side, ImmutableList<ZipReader> sides)
        {
            var cursor = Cursor.Create(CursorNode.Empty with { Indexed = new IndexedCursor(side) });
            return Serialize(sides.Aggregate(cursor, (agg, s) => agg.AddSubTree(
                s.LastCursor != null ? Deserialize(s.LastCursor) : Cursor.Create(CursorNode.CreateEndOfData()),
                agg.GetRootKey())));
        }

        private static bool IsMarker(Cursor cursor)
        {
            return cursor.GetRootNode().EndOfData != null && cursor.GetNodeCount() == 1;
        }

        private Task<ImmutableList<RelayEdge<INode>>> FilterAsync(
            ImmutableList<RelayEdge<INode>> nodes,
            INodeFilter? filter,
            bool consistentRead,
            CancellationToken cancellationToken)
        {
            return nodeFilterService.IsPostFilteringRequired(filter)
                ? WhereAsync(nodes, node => nodeFilterService.IsFilterMatchAsync(node.Node, filter, consistentRead, cancellationToken))
                : Task.FromResult(nodes);
        }

        private static async Task<ImmutableList<RelayEdge<T>>> WhereAsync<T>(ImmutableList<RelayEdge<T>> items, Func<RelayEdge<T>, Task<bool>> isMatchAsync)
        {
            var matches = await Task.WhenAll(items.Select(isMatchAsync)).ConfigureAwait(false);
            return [.. items.Where((_, i) => matches[i])];
        }

        private static ConnectionArguments ToPage(int size, string? cursor, bool forward)
        {
            var count = (int)QueryDecisions.ReadSize(size, false, int.MaxValue);
            return forward ? ConnectionArguments.GetFirst(count, cursor) : ConnectionArguments.GetLast(count, cursor);
        }

        private static bool HasMore(PageInfo pageInfo, bool forward)
        {
            return forward ? pageInfo.HasNextPage : pageInfo.HasPreviousPage;
        }

        private static string GetNodeId(Cursor cursor)
        {
            var node = cursor.GetRootNode();
            return node.HasType?.Subject ?? node.HasProp?.Subject ?? throw NotForThisQuery();
        }

        // The node whose edge it is, and the edge
        private static (string NodeId, EdgeKey Key) GetEdgeOfCursor(CursorNode node)
        {
            return node switch
            {
                { HasInEdge: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.Subject, c.NodeOutId)),
                { HasInEdgeProp: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.Subject, c.NodeOutId)),
                { HasOutEdge: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.NodeInId, c.Subject)),
                { HasOutEdgeProp: { } c } => (c.Subject, new EdgeKey(c.EdgeTypeName, c.NodeInId, c.Subject)),
                _ => throw NotForThisQuery(),
            };
        }

        private static Cursor GetChildCursor(Cursor cursor)
        {
            var children = cursor.GetSubTrees(cursor.GetRootKey());
            return children.Count == 1 ? children[0] : throw NotForThisQuery();
        }

        private string AddIndex(string cursor, int index)
        {
            return Serialize(Deserialize(cursor).AddAsParentToRoot(CursorNode.Empty with { Indexed = new IndexedCursor(index) }));
        }

        private Cursor Deserialize(string cursor)
        {
            return cursorSerializer.Deserialize(cursor);
        }

        private string Serialize(Cursor cursor)
        {
            return cursorSerializer.Serialize(cursor);
        }

        private static GraphlessDBOperationException NotForThisQuery()
        {
            return new GraphlessDBOperationException("Invalid cursor for query");
        }

        // One side of a zip: the items that have been read but not taken, and the cursor of the last one taken
        private sealed class ZipReader(IAsyncEnumerable<QueryBatch<INode>> batches, string? lastCursor) : IAsyncDisposable
        {
            private readonly IAsyncEnumerator<QueryBatch<INode>> _batches = batches.GetAsyncEnumerator();
            private readonly Queue<RelayEdge<INode>> _items = new();
            private bool _isEnded;

            public string? LastCursor { get; private set; } = lastCursor;

            public _IZipSide State => _items.Count > 0 ? ZipSide.create_HasItem() : _isEnded ? ZipSide.create_IsEnded() : ZipSide.create_IsUnread();

            public INode Take()
            {
                var item = _items.Dequeue();
                LastCursor = item.Cursor;
                return item.Node;
            }

            public async Task FillAsync()
            {
                while (_items.Count == 0 && !_isEnded)
                {
                    _isEnded = !await _batches.MoveNextAsync().ConfigureAwait(false);
                    if (!_isEnded)
                    {
                        _batches.Current.Items.ForEach(_items.Enqueue);
                    }
                }
            }

            public ValueTask DisposeAsync()
            {
                return _batches.DisposeAsync();
            }
        }
    }
}
