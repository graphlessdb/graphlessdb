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
using System.Globalization;
using System.Linq;
using System.Numerics;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Text;
using GraphlessDB.Verified.GraphDecision;
using GraphlessDB.Verified.LockDecision;
using GraphlessDB.Verified.StoreDecision;
using Microsoft.Extensions.Logging;
using GraphDecisions = GraphlessDB.Verified.GraphDecision.__default;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed class RDFTripleGraphQueryService(
        IGraphSettingsService graphSettingsService,
        IRDFTripleFactory rdfTripleFactory,
        IRDFTripleStore rdfTripleStore,
        IGraphCursorSerializationService cursorSerializer,
        ILogger<RDFTripleGraphQueryService> logger) : IGraphQueryService
    {
        public async Task ClearAsync(CancellationToken cancellationToken)
        {
            var settings = graphSettingsService.GetGraphSettings();
            await Task.WhenAll(Enumerable
                .Range(0, settings.PartitionCount)
                .Select(partition => ClearPartitionAsync(partition, settings, cancellationToken))).ConfigureAwait(false);
        }

        private async Task ClearPartitionAsync(int partition, GraphSettings settings, CancellationToken cancellationToken)
        {
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var rdfRequest = new QueryRDFTriplesByPartitionAndPredicateRequest(
                    settings.TableName,
                    partition.ToString(CultureInfo.InvariantCulture),
                    // With the # so as not to find those of a graph with a name that begins with this one's
                    $"{settings.GraphName}#",
                    null,
                    true,
                    1000,
                    false,
                    true);

                var response = await rdfTripleStore.QueryRDFTriplesByPartitionAndPredicateAsync(rdfRequest, cancellationToken).ConfigureAwait(false);
                if (response.Items.IsEmpty)
                {
                    return;
                }

                var mutId = new MutationId(Guid.NewGuid().ToString());
                var deleteItems = response
                    .Items
                    .Select(r => WriteRDFTriple.Create(new DeleteRDFTriple(settings.TableName, r.AsKey(), VersionDetailCondition.None)))
                    .ToImmutableList();

                var writeRequest = new WriteRDFTriplesRequest(mutId.Next(), true, deleteItems);
                await rdfTripleStore.WriteRDFTriplesAsync(writeRequest, cancellationToken).ConfigureAwait(false);
                if (!response.HasNextPage)
                {
                    return;
                }
            }
        }

        public async Task<TryGetNodesResponse> TryGetNodesAsync(
            TryGetNodesRequest request,
            CancellationToken cancellationToken)
        {
            if (request.Ids.IsEmpty)
            {
                return new TryGetNodesResponse([]);
            }

            var rdfRequest = ToReadRDFTriplesRequest(
                request, graphSettingsService.GetGraphSettings());

            var rdfResponse = await rdfTripleStore
                .GetRDFTriplesAsync(rdfRequest, cancellationToken).ConfigureAwait(false);

            return ToTryGetNodesResponse(rdfResponse);
        }

        private TryGetNodesResponse ToTryGetNodesResponse(GetRDFTriplesResponse response)
        {
            return new TryGetNodesResponse([.. response
                .Items
                .Select(rdfTriple => rdfTriple != null
                    ? new RelayEdge<INode>(cursorSerializer.Serialize(Cursor.Create(CursorNode.Empty with { HasType = new HasTypeCursor(rdfTriple.Subject, rdfTriple.Partition, []) })), rdfTripleFactory.GetNode(rdfTriple))
                    : null)]);
        }

        private static GetRDFTriplesRequest ToReadRDFTriplesRequest(
            TryGetNodesRequest request, GraphSettings options)
        {
            return new GetRDFTriplesRequest(
                options.TableName,
                [.. request
                    .Ids
                    .Select(id => new RDFTripleKey(id, new HasType(options.GraphName, GlobalId.Parse(id).TypeName, id).ToString()))],
                request.ConsistentRead);
        }

        public async Task<TryGetEdgesResponse> TryGetEdgesAsync(
            TryGetEdgesRequest request,
            CancellationToken cancellationToken)
        {
            if (request.Keys.IsEmpty)
            {
                return new TryGetEdgesResponse([]);
            }

            var options = graphSettingsService.GetGraphSettings();
            var rdfRequest = ToReadRDFTriplesRequest(request, options);
            var rdfResponse = await rdfTripleStore.GetRDFTriplesAsync(rdfRequest, cancellationToken).ConfigureAwait(false);

            return new TryGetEdgesResponse([.. rdfResponse
                .Items
                .Select((rdfTriple, i) =>
                {
                    if (rdfTriple == null)
                    {
                        return null;
                    }

                    var edgeCursor = Cursor.Create(CursorNode.Empty with
                    {
                        HasInEdge = new HasInEdgeCursor(rdfRequest.Keys[i].Subject, request.Keys[i].TypeName, request.Keys[i].OutId)
                    });

                    return new RelayEdge<IEdge>(
                        cursorSerializer.Serialize(edgeCursor),
                        rdfTripleFactory.GetEdge(rdfTriple));
                })]);
        }

        private static GetRDFTriplesRequest ToReadRDFTriplesRequest(
            TryGetEdgesRequest request, GraphSettings options)
        {
            return new GetRDFTriplesRequest(
                options.TableName,
                [.. request
                    .Keys
                    .Select(key => new RDFTripleKey(
                        key.InId,
                        new HasInEdge(options.GraphName, GlobalId.Parse(key.InId).TypeName, key.TypeName, key.InId, key.OutId).ToString()))],
                request.ConsistentRead);
        }

        public async Task<TryGetVersionedNodesResponse> TryGetVersionedNodesAsync(
            TryGetVersionedNodesRequest request,
            CancellationToken cancellationToken)
        {
            if (request.Keys.IsEmpty)
            {
                return new TryGetVersionedNodesResponse([]);
            }

            var options = graphSettingsService.GetGraphSettings();

            var rdfRequest = new GetRDFTriplesRequest(
                options.TableName,
                [.. request
                    .Keys
                    .Select(key => new RDFTripleKey(
                        key.Id,
                        new HasBlob(options.GraphName, GlobalId.Parse(key.Id).TypeName, key.Version).ToString()))],
                request.ConsistentRead);

            var rdfResponse = await rdfTripleStore
                .GetRDFTriplesAsync(rdfRequest, cancellationToken).ConfigureAwait(false);

            var nodes = rdfResponse
                .Items
                .Select(rdfTriple => rdfTriple != null ? new RelayEdge<INode>(
                    cursorSerializer.Serialize(Cursor.Create(CursorNode.Empty with { HasType = new HasTypeCursor(rdfTriple.Subject, rdfTriple.Partition, []) })), // TODO Check
                    AsVersionedNode(rdfTriple)) : null)
                .ToImmutableList();

            return new TryGetVersionedNodesResponse(nodes);
        }

        private INode AsVersionedNode(RDFTriple value)
        {
            try
            {
                var predicate = HasBlob.Parse(value.Predicate);
                var versionDetail = new VersionDetail(predicate.Version, 0);
                var rdfTriple = new RDFTriple(value.Subject, value.Predicate, value.IndexedObject, value.Object, value.Partition, versionDetail);
                return rdfTripleFactory.GetNode(rdfTriple);
            }
            catch (Exception)
            {
                logger.CouldNotConvertRDFTripleToVersionedNode(value);
                throw;
            }
        }

        public async Task<GetConnectionResponse> GetConnectionByTypeAsync(
            GetConnectionByTypeRequest request,
            CancellationToken cancellationToken)
        {
            var cursorKey = GetCursorNode(request.ConnectionArguments) is { } node
                ? node.HasType?.Subject ?? throw new NotSupportedException("Cursor type not supported")
                : null;

            var page = await ReadPartitionsAsync(
                HasType.ByType(graphSettingsService.GetGraphSettings().GraphName, request.TypeName),
                [(string.Empty, null)],
                cursorKey,
                request.ConnectionArguments,
                GetScanIndexForward(request.ConnectionArguments),
                cancellationToken).ConfigureAwait(false);

            // The index can be out of date. If that matters, the nodes are read from the table.
            var nodes = request.ConsistentRead
                ? (await TryGetNodesAsync(new TryGetNodesRequest([.. page.Rows.Select(row => row.Item.Subject)], true), cancellationToken).ConfigureAwait(false))
                    .Nodes
                    .Select(node => node?.Node)
                    .ToImmutableList()
                : [.. page.Rows.Select(row => (INode?)rdfTripleFactory.GetNode(row.Item))];

            return ToConnectionResponse(page, nodes, request.ConnectionArguments);
        }

        public Task<GetConnectionResponse> GetConnectionByTypeAndPropertyNameAsync(
            GetConnectionByTypeAndPropertyNameRequest request,
            CancellationToken cancellationToken)
        {
            return GetConnectionByPropertyAsync(
                request.TypeName,
                request.PropertyName,
                [(string.Empty, null)],
                request.OrderDesc,
                request.ConnectionArguments,
                request.ConsistentRead,
                cancellationToken);
        }

        public Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValueAsync(
            GetConnectionByTypePropertyNameAndValueRequest request,
            CancellationToken cancellationToken)
        {
            return GetConnectionByPropertyAsync(
                request.TypeName,
                request.PropertyName,
                [GetValueFilter(request.PropertyOperator, request.PropertyValue)],
                request.OrderDesc,
                request.ConnectionArguments,
                request.ConsistentRead,
                cancellationToken);
        }

        public Task<GetConnectionResponse> GetConnectionByTypePropertyNameAndValuesAsync(
            GetConnectionByTypePropertyNameAndValuesRequest request,
            CancellationToken cancellationToken)
        {
            return GetConnectionByPropertyAsync(
                request.TypeName,
                request.PropertyName,
                [.. request.PropertyValues.Select(value => GetValueFilter(request.PropertyOperator, value))],
                request.OrderDesc,
                request.ConnectionArguments,
                request.ConsistentRead,
                cancellationToken);
        }

        private async Task<GetConnectionResponse> GetConnectionByPropertyAsync(
            string typeName,
            string propertyName,
            ImmutableList<(string KeyPrefix, Func<string, bool>? IsMatch)> filters,
            bool orderDesc,
            ConnectionArguments page,
            bool consistentRead,
            CancellationToken cancellationToken)
        {
            string? cursorKey = null;
            if (GetCursorNode(page) is { } node)
            {
                var cursor = node.HasProp ?? throw new NotSupportedException("Cursor type not supported");
                cursorKey = $"{cursor.PropertyValue}#{cursor.Subject}";
            }

            var rowPage = await ReadPartitionsAsync(
                HasProp.PropertiesByTypeAndPropertyName(graphSettingsService.GetGraphSettings().GraphName, typeName, propertyName),
                filters,
                cursorKey,
                page,
                GetScanIndexForward(page, orderDesc),
                cancellationToken).ConfigureAwait(false);

            var nodes = await GetNodesOfRowsAsync([.. rowPage.Rows.Select(row => row.Item)], consistentRead, cancellationToken).ConfigureAwait(false);
            return ToConnectionResponse(rowPage, nodes, page);
        }

        // The node that each row of the index is for, or null if the node no longer has the row. The index can be out of
        // date, and have the row for a property's old value, its new value, or both. IndexedReads.tla shows what can happen.
        private async Task<ImmutableList<INode?>> GetNodesOfRowsAsync(ImmutableList<RDFTriple> rows, bool consistentRead, CancellationToken cancellationToken)
        {
            var nodesById = await GetNodesByIdAsync(rows.Select(row => row.Subject), consistentRead).ConfigureAwait(false);
            if (!consistentRead)
            {
                // Either could be the one that is out of date. A node is read again for all of its rows, or it could be found twice.
                var doubtful = rows.Where(row => !HasRow(row)).Select(row => row.Subject).ToImmutableList();
                nodesById = nodesById.SetItems(await GetNodesByIdAsync(doubtful, true).ConfigureAwait(false));
            }

            // An earlier version of the library could store a value differently, and then the row is still in the table
            var unknown = rows.Where(row => nodesById[row.Subject] != null && !HasRow(row)).Select(row => row.AsKey()).ToImmutableList();
            var stored = unknown.IsEmpty
                ? []
                : (await rdfTripleStore.GetRDFTriplesAsync(
                    new GetRDFTriplesRequest(graphSettingsService.GetGraphSettings().TableName, unknown, true), cancellationToken).ConfigureAwait(false))
                    .Items
                    .OfType<RDFTriple>()
                    .Select(row => row.AsKey())
                    .ToImmutableHashSet();

            // The node may have changed before the row was read. If it is still the same, it has the row.
            var nodesBefore = nodesById;
            nodesById = nodesById.SetItems(await GetNodesByIdAsync(stored.Select(key => key.Subject), true).ConfigureAwait(false));
            return [.. rows
                .Select(row => GraphDecisions.IsRowOfNode(
                    nodesById[row.Subject] != null,
                    HasRow(row),
                    stored.Contains(row.AsKey()),
                    nodesById[row.Subject]?.Version.NodeVersion == nodesBefore[row.Subject]?.Version.NodeVersion)
                    ? nodesById[row.Subject]
                    : null)];

            bool HasRow(RDFTriple row)
            {
                return nodesById[row.Subject] is { } node && rdfTripleFactory.GetHasPropRDFTriples(node).Any(r => r.Predicate == row.Predicate);
            }

            async Task<ImmutableDictionary<string, INode?>> GetNodesByIdAsync(IEnumerable<string> nodeIds, bool consistent)
            {
                var ids = nodeIds.Distinct().ToImmutableList();
                var response = await TryGetNodesAsync(new TryGetNodesRequest(ids, consistent), cancellationToken).ConfigureAwait(false);
                return ids.Zip(response.Nodes).ToImmutableDictionary(e => e.First, e => e.Second?.Node);
            }
        }

        // Nodes that are null are left out, but the next page still follows the last row
        private GetConnectionResponse ToConnectionResponse(RowPage page, ImmutableList<INode?> nodes, ConnectionArguments connectionArguments)
        {
            var cursors = page.Rows.Select(row => ToCursor(row.Item)).ToImmutableList();
            var edges = nodes
                .Zip(cursors)
                .Where(e => e.First != null)
                .Select(e => new RelayEdge<INode>(e.Second, e.First!))
                .ToImmutableList();

            return new GetConnectionResponse(
                new Connection<RelayEdge<INode>, INode>(edges, ToPageInfo(page, connectionArguments, cursors)));
        }

        // Every partition is read for every filter
        private async Task<RowPage> ReadPartitionsAsync(
            string prefix,
            ImmutableList<(string KeyPrefix, Func<string, bool>? IsMatch)> filters,
            string? cursorKey,
            ConnectionArguments page,
            bool forward,
            CancellationToken cancellationToken)
        {
            var options = graphSettingsService.GetGraphSettings();
            var limit = GetLimit(page);
            var pages = await Task.WhenAll(Enumerable
                .Range(0, options.PartitionCount)
                .Select(partition => partition.ToString(CultureInfo.InvariantCulture))
                .SelectMany(partition => filters.Select(filter => RowPages.ReadAsync(
                    new RowQuery(
                        prefix,
                        filter.KeyPrefix,
                        filter.IsMatch,
                        (predicateBeginsWith, startPredicate) => rdfTripleStore.QueryRDFTriplesByPartitionAndPredicateAsync(
                            new QueryRDFTriplesByPartitionAndPredicateRequest(
                                options.TableName,
                                partition,
                                predicateBeginsWith,
                                // The predicate of a node's row ends with its id
                                startPredicate != null
                                    ? new RDFTripleKeyWithPartition(startPredicate.Split('#')[^1], startPredicate, partition)
                                    : null,
                                forward,
                                limit,
                                true,
                                false),
                            cancellationToken)),
                    cursorKey,
                    forward,
                    limit)))).ConfigureAwait(false);

            return RowPages.Merge(pages, forward, limit);
        }

        // Only the beginning of a long value is in the predicate, and a value can contain the # that is after it
        private static (string KeyPrefix, Func<string, bool>? IsMatch) GetValueFilter(PropertyOperator propertyOperator, string propertyValue)
        {
            var value = Utf8Text.ToWellFormed(propertyValue);
            var keyText = RDFTripleFactory.GetKeyText(value);
            return propertyOperator switch
            {
                PropertyOperator.Equals => ($"{keyText}#", stored => stored == value),
                PropertyOperator.StartsWith => (keyText, keyText == value ? null : stored => stored.StartsWith(value, StringComparison.Ordinal)),
                _ => throw new NotSupportedException("Property operator not supported"),
            };
        }

        public Task<ToEdgeQueryResponse> GetInToEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            CancellationToken cancellationToken)
        {
            return GetEdgeConnectionAsync(request, [HasInEdge.Name], cancellationToken);
        }

        public Task<ToEdgeQueryResponse> GetOutToEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            CancellationToken cancellationToken)
        {
            return GetEdgeConnectionAsync(request, [HasOutEdge.Name], cancellationToken);
        }

        public Task<ToEdgeQueryResponse> GetInAndOutToEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            CancellationToken cancellationToken)
        {
            return request.EdgeTypeName == null
                ? throw new NotSupportedException("In and out to all edge types is not supported")
                : GetEdgeConnectionAsync(request, [HasInEdge.Name, HasOutEdge.Name], cancellationToken);
        }

        // The edges of each node in turn. Those of one node are in order of the property, if any, and then of their ids.
        // The key of an edge is the same in both directions, so one from a node to itself is found once.
        private async Task<ToEdgeQueryResponse> GetEdgeConnectionAsync(
            ToEdgeQueryRequest request,
            ImmutableList<string> directions,
            CancellationToken cancellationToken)
        {
            if (request.EdgeTypeName == null && (request.OrderBy != null || request.FilterBy != null))
            {
                throw new NotSupportedException("Ordering and / or filtering when searching for all edge types is not supported");
            }

            if (request.FilterBy != null && request.OrderBy != null && request.FilterBy.PropertyName != request.OrderBy.PropertyName)
            {
                throw new NotSupportedException("Using different properties for filtering and ordering is not supported");
            }

            var options = graphSettingsService.GetGraphSettings();
            var forward = GetScanIndexForward(request.ConnectionArguments, request.OrderBy?.Direction == OrderDirection.Desc);
            var limit = GetLimit(request.ConnectionArguments);
            var (keyPrefix, isMatch) = request.FilterBy != null
                ? GetValueFilter(request.FilterBy.PropertyOperator, request.FilterBy.PropertyValue)
                : (KeyPrefix: string.Empty, IsMatch: null);

            // The cursor is an edge of one of the nodes. The nodes before that one have been read.
            var nodes = request.NodeConnection.Edges;
            string? cursorKey = null;
            if (GetCursorNode(request.ConnectionArguments) is { EndOfData: null } cursorNode)
            {
                (var nodeId, cursorKey) = GetEdgeCursorKey(cursorNode, request);
                var index = nodes.FindIndex(n => n.Node.Id == nodeId);
                nodes = index < 0
                    ? throw new GraphlessDBOperationException("The cursor is not for an edge of these nodes")
                    : nodes.RemoveRange(0, index);
            }

            var pages = await Task.WhenAll(nodes.Select(async (node, i) =>
            {
                var directionPages = await Task.WhenAll(directions.Select(direction => RowPages.ReadAsync(
                    new RowQuery(
                        GetEdgePrefix(options, request, direction),
                        keyPrefix,
                        isMatch,
                        (predicateBeginsWith, startPredicate) => rdfTripleStore.QueryRDFTriplesAsync(
                            new QueryRDFTriplesRequest(
                                options.TableName,
                                node.Node.Id,
                                predicateBeginsWith,
                                startPredicate != null ? new RDFTripleKey(node.Node.Id, startPredicate) : null,
                                forward,
                                limit,
                                request.ConsistentRead,
                                false),
                            cancellationToken)),
                    i == 0 ? cursorKey : null,
                    forward,
                    limit))).ConfigureAwait(false);

                return RowPages.Merge(directionPages, forward, limit);
            })).ConfigureAwait(false);

            var page = RowPages.Truncate(
                [.. pages.SelectMany(p => p.Rows)],
                pages.Any(p => p.HasNextPage),
                limit);

            // The rows are in the order of the nodes, so each belongs to the one that its position says
            var parents = pages.SelectMany((p, i) => p.Rows.Select(_ => nodes[i]));
            var edges = page
                .Rows
                .Zip(parents)
                .Select(e => ToEdge(e.First.Item, e.Second))
                .ToImmutableList();

            return new ToEdgeQueryResponse(
                new Connection<RelayEdge<EdgeKey>, EdgeKey>(edges, ToPageInfo(page, request.ConnectionArguments, [.. edges.Select(e => e.Cursor)])));
        }

        private static string GetEdgePrefix(GraphSettings options, ToEdgeQueryRequest request, string direction)
        {
            var isIn = direction == HasInEdge.Name;
            var propertyName = request.FilterBy?.PropertyName ?? request.OrderBy?.PropertyName;
            if (request.EdgeTypeName == null)
            {
                return isIn
                    ? HasInEdge.EdgesByTypeNodeInType(options.GraphName, request.NodeTypeName)
                    : HasOutEdge.EdgesByTypeNodeOutType(options.GraphName, request.NodeTypeName);
            }

            if (propertyName == null)
            {
                return isIn
                    ? HasInEdge.EdgesByTypeNodeInTypeAndEdgeType(options.GraphName, request.NodeTypeName, request.EdgeTypeName)
                    : HasOutEdge.EdgesByTypeNodeOutTypeAndEdgeType(options.GraphName, request.NodeTypeName, request.EdgeTypeName);
            }

            return isIn
                ? HasInEdgeProp.EdgesByTypeNodeInTypeEdgeTypeAndPropertyName(options.GraphName, request.NodeTypeName, request.EdgeTypeName, propertyName)
                : HasOutEdgeProp.EdgesByTypeNodeOutTypeEdgeTypeAndPropertyName(options.GraphName, request.NodeTypeName, request.EdgeTypeName, propertyName);
        }

        // The node whose edge it is, and what comes after the prefix in the edge's predicate
        private static (string NodeId, string Key) GetEdgeCursorKey(CursorNode node, ToEdgeQueryRequest request)
        {
            var hasProperty = request.FilterBy != null || request.OrderBy != null;
            var (nodeId, edgeKey, value) = node switch
            {
                { HasInEdge: { } c } when !hasProperty => (c.Subject, new EdgeKey(c.EdgeTypeName, c.Subject, c.NodeOutId), null),
                { HasOutEdge: { } c } when !hasProperty => (c.Subject, new EdgeKey(c.EdgeTypeName, c.NodeInId, c.Subject), null),
                { HasInEdgeProp: { } c } when hasProperty => (c.Subject, new EdgeKey(c.EdgeTypeName, c.Subject, c.NodeOutId), c.PropertyValue),
                { HasOutEdgeProp: { } c } when hasProperty => (c.Subject, new EdgeKey(c.EdgeTypeName, c.NodeInId, c.Subject), c.PropertyValue),
                _ => throw new NotSupportedException("Cursor type not supported"),
            };

            var start = hasProperty ? $"{value}#" : request.EdgeTypeName == null ? $"{edgeKey.TypeName}#" : string.Empty;
            return (nodeId, $"{start}{edgeKey.InId}#{edgeKey.OutId}");
        }

        private RelayEdge<EdgeKey> ToEdge(RDFTriple row, RelayEdge<INode> parent)
        {
            IPredicate predicate = row.Predicate switch
            {
                var p when HasInEdge.IsPredicate(p) => HasInEdge.Parse(p),
                var p when HasOutEdge.IsPredicate(p) => HasOutEdge.Parse(p),
                var p when HasInEdgeProp.IsPredicate(p) => HasInEdgeProp.Parse(p),
                var p when HasOutEdgeProp.IsPredicate(p) => HasOutEdgeProp.Parse(p),
                _ => throw new GraphlessDBOperationException("Expected HasInEdge, HasInEdgeProp, HasOutEdge or HasOutEdgeProp type"),
            };

            var key = ToEdgeKey(predicate);
            var nodeId = predicate is HasInEdge or HasInEdgeProp ? key.InId : key.OutId;
            if (row.Subject != nodeId)
            {
                throw new GraphlessDBOperationException("Invalid predicate for subject");
            }

            var cursor = cursorSerializer.Deserialize(parent.Cursor).AddAsParentToRoot(ToCursorNode(row));
            return new RelayEdge<EdgeKey>(cursorSerializer.Serialize(cursor), key);
        }

        public async Task PutAsync(
            PutRequest request,
            CancellationToken cancellationToken)
        {
            if (!request.EdgeByPropChecks.IsEmpty)
            {
                throw new NotSupportedException("EdgeByPropChecks are not currently supported");
            }

            var entities = request.PutEntities;
            var nodes = entities.OfType<INode>().ToImmutableDictionary(node => node.Id);
            var edges = entities.OfType<IEdge>().ToImmutableDictionary(edge => edge.ToEdgeKey());
            var checks = request.AllEdgesCheckForNodes.ToImmutableDictionary(node => node.Id);
            var unprotectedIds = request.NoEdgeChecksForNodeIds.ToImmutableHashSet();

            // Every node that is put, checked, or at either end of an edge that is put
            var nodeWrites = await Task.WhenAll(nodes
                .Keys
                .Concat(checks.Keys)
                .Concat(edges.Keys.SelectMany(key => new[] { key.InId, key.OutId }))
                .Distinct()
                // Those that need nothing to be read are first, so if several cannot be written, the error is for one of them
                .OrderBy(id => nodes.TryGetValue(id, out var node) && !GetNodePut(node).is_CreateNode)
                .Select(id => GetNodeWritesAsync(
                    id,
                    nodes.GetValueOrDefault(id),
                    checks.GetValueOrDefault(id),
                    edges,
                    request.WithoutNodeEdgeChecks || unprotectedIds.Contains(id),
                    cancellationToken))).ConfigureAwait(false);

            var edgeWrites = await Task.WhenAll(edges.Values.Select(edge => GetEdgeWritesAsync(edge, cancellationToken))).ConfigureAwait(false);

            await rdfTripleStore.WriteRDFTriplesAsync(
                new WriteRDFTriplesRequest(
                    request.MutationId.Next(),
                    false,
                    [.. nodeWrites.Concat(edgeWrites).SelectMany(writes => writes)]),
                cancellationToken).ConfigureAwait(false);
        }

        // What to write for a node, as decided by src/Verification/GraphDecision.dfy. Graph.dfy proves that the graph then
        // stays consistent, however many puts there are at once.
        private async Task<ImmutableList<WriteRDFTriple>> GetNodeWritesAsync(
            string id,
            INode? node,
            INode? check,
            ImmutableDictionary<EdgeKey, IEdge> edges,
            bool isUnprotected,
            CancellationToken cancellationToken)
        {
            var options = graphSettingsService.GetGraphSettings();
            var key = new RDFTripleKey(id, new HasType(options.GraphName, GlobalId.Parse(id).TypeName, id).ToString());
            var operation = GetNodePut(node);
            var version = (node ?? check)?.Version ?? VersionDetail.New;
            var touching = edges.Values.Where(edge => edge.InId == id || edge.OutId == id).ToImmutableList();
            var read = operation.is_DeleteNode && !isUnprotected
                ? await ReadBeforeDeleteAsync(key, version, check != null, edges, touching.Count, cancellationToken).ConfigureAwait(false)
                : NodeRead.Default();

            var write = GraphDecisions.DecideNode(
                operation,
                ToVersion(version),
                touching.IsEmpty
                    ? EdgePuts.create_NoEdgePuts()
                    : touching.All(edge => GetEdgePut(edge).is_EdgeIsRemoved) ? EdgePuts.create_OnlyRemoves() : EdgePuts.create_SomeAdded(),
                check != null,
                isUnprotected,
                read);

            switch (write)
            {
                case { is_NothingToWrite: true }:
                    return [];
                case { is_Refused: true }:
                    throw new GraphlessDBOperationException(operation switch
                    {
                        { is_NotPut: true } => "Specify WithoutNodeEdgeChecks or all nodes which have edge updates must be supplied in either PutEntities or CheckNodes",
                        { is_CreateNode: true } => "Checking node and edges on a new entity is not supported",
                        _ => "A node cannot be deleted while it has edges, unless they are deleted in the same request",
                    });
                case { is_OutOfDate: true }:
                    throw new GraphlessDBConcurrencyException("The node to be deleted is out of date");
                case { is_SetEdgesVersion: true }:
                    return [WriteRDFTriple.Create(new UpdateRDFTripleAllEdgesVersion(
                        options.TableName, key, ToCondition(write.dtor_condition), (int)write.dtor_edges))];
                case { is_CountEdge: true }:
                    return [WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion(options.TableName, key, VersionDetailCondition.None))];
                case { is_CheckNode: true }:
                    return [WriteRDFTriple.Create(new CheckRDFTripleVersion(options.TableName, key, ToCondition(write.dtor_condition)))];
                default:
                    break;
            }

            // The rows are read after the version is known, or by the caller having read the version being replaced
            var stored = operation.is_CreateNode
                ? []
                : await GetPropRdfTriplesAsync(id, cancellationToken).ConfigureAwait(false);
            var wanted = operation.is_DeleteNode
                ? []
                : rdfTripleFactory.GetHasPropRDFTriples(node!);
            var item = rdfTripleFactory.GetHasTypeRDFTriple(node!);
            return
            [
                write switch
                {
                    { is_AddNode: true } => WriteRDFTriple.Create(new AddRDFTriple(options.TableName, item)),
                    { is_ReplaceNode: true } => WriteRDFTriple.Create(new UpdateRDFTriple(options.TableName, item, ToCondition(write.dtor_condition))),
                    { is_RemoveNode: true } => WriteRDFTriple.Create(new DeleteRDFTriple(options.TableName, key, ToCondition(write.dtor_condition))),
                    _ => throw new NotSupportedException(),
                },
                WriteRDFTriple.Create(new AddRDFTriple(options.TableName, rdfTripleFactory.GetHasBlobRDFTriple(node!))),
                .. GetRowChanges(options.TableName, stored, wanted),
            ];
        }

        // Its version, and then whether it has edges other than those being put
        private async Task<_INodeRead> ReadBeforeDeleteAsync(
            RDFTripleKey key,
            VersionDetail version,
            bool isChecked,
            ImmutableDictionary<EdgeKey, IEdge> edges,
            int touchingCount,
            CancellationToken cancellationToken)
        {
            var options = graphSettingsService.GetGraphSettings();
            var response = await rdfTripleStore.GetRDFTriplesAsync(new GetRDFTriplesRequest(options.TableName, [key], true), cancellationToken).ConfigureAwait(false);
            var stored = response.Items.Single()?.VersionDetail is { } value
                ? Option<_IVersion>.create_Some(ToVersion(value))
                : Option<_IVersion>.create_None();
            if (GraphDecisions.IsStale(ToVersion(version), isChecked, stored))
            {
                return NodeRead.create(stored, true);
            }

            var typeName = GlobalId.Parse(key.Subject).TypeName;
            var hasOtherEdges = await Task.WhenAll(
                HasOtherEdgeAsync(HasInEdge.EdgesByTypeNodeInType(options.GraphName, typeName), p => ToEdgeKey(HasInEdge.Parse(p))),
                HasOtherEdgeAsync(HasOutEdge.EdgesByTypeNodeOutType(options.GraphName, typeName), p => ToEdgeKey(HasOutEdge.Parse(p)))).ConfigureAwait(false);

            return NodeRead.create(stored, hasOtherEdges.Any(has => has));

            async Task<bool> HasOtherEdgeAsync(string predicateBeginsWith, Func<string, EdgeKey> parse)
            {
                RDFTripleKey? startKey = null;
                while (true)
                {
                    // One more than those being put is enough
                    var page = await rdfTripleStore.QueryRDFTriplesAsync(
                        new QueryRDFTriplesRequest(options.TableName, key.Subject, predicateBeginsWith, startKey, true, touchingCount + 1, true, false),
                        cancellationToken).ConfigureAwait(false);
                    if (page.Items.Any(item => !edges.ContainsKey(parse(item.Predicate))))
                    {
                        return true;
                    }

                    if (!page.HasNextPage || page.Items.IsEmpty)
                    {
                        return false;
                    }

                    startKey = page.Items[^1].AsKey();
                }
            }
        }

        // An edge's row has a stamp, which is different each time that it is written. The property rows are only right to
        // change if they were read after a stamp that is still there when the change is made.
        private async Task<ImmutableList<WriteRDFTriple>> GetEdgeWritesAsync(IEdge edge, CancellationToken cancellationToken)
        {
            var options = graphSettingsService.GetGraphSettings();
            var operation = GetEdgePut(edge);
            var stamp = NewStamp();
            var items = rdfTripleFactory
                .GetHasEdgeRDFTriples(edge)
                .Select(item => item with { VersionDetail = stamp })
                .ToImmutableList();
            var wanted = operation.is_EdgeIsRemoved ? [] : rdfTripleFactory.GetHasEdgePropRDFTriples(edge);
            if (operation.is_EdgeIsNew)
            {
                return
                [
                    .. items.Select(item => WriteRDFTriple.Create(new AddRDFTriple(options.TableName, item))),
                    .. GetRowChanges(options.TableName, [], wanted),
                ];
            }

            var response = await rdfTripleStore.GetRDFTriplesAsync(
                new GetRDFTriplesRequest(options.TableName, [.. items.Select(item => item.AsKey())], true),
                cancellationToken).ConfigureAwait(false);
            var conditions = response
                .Items
                .Select(item => GraphDecisions.EdgeCondition(item == null
                    ? StampRead.create_EdgeIsMissing()
                    : item.VersionDetail == null ? StampRead.create_Unstamped() : StampRead.create_Stamped(ToVersion(item.VersionDetail))))
                .Select(condition => condition.is_Some
                    ? ToCondition(condition.dtor_value)
                    : throw new GraphlessDBConcurrencyException("The edge to be changed is not there"))
                .ToImmutableList();
            var stored = await GetEdgePropRdfTriplesAsync(edge.ToEdgeKey(), cancellationToken).ConfigureAwait(false);
            var history = operation.is_EdgeIsRemoved ? rdfTripleFactory.GetHadEdgeRDFTriples(edge) : [];
            return
            [
                .. items.Select((item, i) => operation.is_EdgeIsRemoved
                    ? WriteRDFTriple.Create(new DeleteRDFTriple(options.TableName, item.AsKey(), conditions[i]))
                    : WriteRDFTriple.Create(new UpdateRDFTriple(options.TableName, item, conditions[i]))),
                .. GetRowChanges(options.TableName, stored, wanted),
                .. history.Select(item => WriteRDFTriple.Create(new AddRDFTriple(options.TableName, item))),
            ];
        }

        private static VersionDetail NewStamp()
        {
            return new VersionDetail(RandomNumberGenerator.GetInt32(int.MaxValue), RandomNumberGenerator.GetInt32(int.MaxValue));
        }

        // The changes that make the stored rows into those that are wanted
        private static ImmutableList<WriteRDFTriple> GetRowChanges(string tableName, ImmutableList<RDFTriple> stored, ImmutableList<RDFTriple> wanted)
        {
            var storedByKey = stored.ToImmutableDictionary(row => row.AsKey());
            var wantedByKey = wanted.ToImmutableDictionary(row => row.AsKey());
            return [.. storedByKey
                .Keys
                .Union(wantedByKey.Keys)
                .Select(key =>
                {
                    var (old, row) = (storedByKey.GetValueOrDefault(key), wantedByKey.GetValueOrDefault(key));
                    return GraphDecisions.ChangeRow(old != null, row != null, old == row) switch
                    {
                        { is_AddRow: true } => WriteRDFTriple.Create(new AddRDFTriple(tableName, row!)),
                        { is_ReplaceRow: true } => WriteRDFTriple.Create(new UpdateRDFTriple(tableName, row!, VersionDetailCondition.None)),
                        { is_RemoveRow: true } => WriteRDFTriple.Create(new DeleteRDFTriple(tableName, key, VersionDetailCondition.None)),
                        _ => null,
                    };
                })
                .OfType<WriteRDFTriple>()];
        }

        private static _IVersion ToVersion(VersionDetail value)
        {
            return Verified.StoreDecision.Version.create(value.NodeVersion, value.AllEdgesVersion);
        }

        private static VersionDetailCondition ToCondition(_ICondition value)
        {
            return new VersionDetailCondition(ToNullable(value.dtor_node), ToNullable(value.dtor_edges));

            static int? ToNullable(_IOption<BigInteger> option)
            {
                return option.is_Some ? (int)option.dtor_value : null;
            }
        }

        public async Task<ImmutableList<RDFTriple>> GetPropRdfTriplesAsync(
            string nodeId,
            CancellationToken cancellationToken)
        {
            var prefix = HasProp.PropertiesByType(graphSettingsService.GetGraphSettings().GraphName, GlobalId.Parse(nodeId).TypeName);
            var rows = ImmutableList<RDFTriple>.Empty;
            QueryRDFTriplesResponse? page = null;
            do
            {
                page = await ReadRowsAsync(nodeId, prefix, page, cancellationToken).ConfigureAwait(false);
                rows = rows.AddRange(page.Items);
            }
            while (page.HasNextPage);

            return rows;
        }

        private Task<QueryRDFTriplesResponse> ReadRowsAsync(
            string nodeId, string prefix, QueryRDFTriplesResponse? previousPage, CancellationToken cancellationToken)
        {
            return rdfTripleStore.QueryRDFTriplesAsync(
                new QueryRDFTriplesRequest(
                    graphSettingsService.GetGraphSettings().TableName,
                    nodeId,
                    prefix,
                    previousPage?.Items[^1].AsKey(),
                    true,
                    1000,
                    true,
                    false),
                cancellationToken);
        }

        // The rows for an edge's properties are among those for all of a node's edges of that type, which can be many. Both
        // of its nodes have the same rows for it, so this only reads all of those for the node which has fewer.
        private async Task<ImmutableList<RDFTriple>> GetEdgePropRdfTriplesAsync(EdgeKey key, CancellationToken cancellationToken)
        {
            var options = graphSettingsService.GetGraphSettings();
            var (inType, outType) = (GlobalId.Parse(key.InId).TypeName, GlobalId.Parse(key.OutId).TypeName);
            var inPrefix = HasInEdgeProp.EdgesByTypeNodeInTypeAndEdgeType(options.GraphName, inType, key.TypeName);
            var outPrefix = HasOutEdgeProp.EdgesByTypeNodeOutTypeAndEdgeType(options.GraphName, outType, key.TypeName);
            var rows = ImmutableList<RDFTriple>.Empty;
            QueryRDFTriplesResponse? inPage = null;
            QueryRDFTriplesResponse? outPage = null;
            while (true)
            {
                var inTask = ReadRowsAsync(key.InId, inPrefix, inPage, cancellationToken);
                var outTask = ReadRowsAsync(key.OutId, outPrefix, outPage, cancellationToken);
                (inPage, outPage) = (await inTask.ConfigureAwait(false), await outTask.ConfigureAwait(false));
                rows = rows
                    .AddRange(inPage.Items.Where(row => ToEdgeKey(HasInEdgeProp.Parse(row.Predicate)).Equals(key)))
                    .AddRange(outPage.Items.Where(row => ToEdgeKey(HasOutEdgeProp.Parse(row.Predicate)).Equals(key)));

                // The rows not yet read, which the other node must have
                var known = rows.Select(row => row.AsKey()).ToImmutableHashSet();
                var others = rows
                    .Select(row => HasInEdgeProp.IsPredicate(row.Predicate)
                        ? new RDFTripleKey(key.OutId, $"{outPrefix}{row.Predicate[inPrefix.Length..]}")
                        : new RDFTripleKey(key.InId, $"{inPrefix}{row.Predicate[outPrefix.Length..]}"))
                    .Where(other => !known.Contains(other))
                    .ToImmutableList();
                switch (GraphDecisions.NextRowsRead(inPage.HasNextPage, outPage.HasNextPage, !others.IsEmpty))
                {
                    case { is_ReadBoth: true }:
                        break;
                    case { is_ReadOthers: true }:
                        var response = await rdfTripleStore.GetRDFTriplesAsync(new GetRDFTriplesRequest(options.TableName, others, true), cancellationToken).ConfigureAwait(false);
                        return rows.AddRange(response.Items.OfType<RDFTriple>());
                    default:
                        return rows;
                }
            }
        }

        private static EdgeKey ToEdgeKey(IPredicate predicate)
        {
            return predicate switch
            {
                HasInEdge p => new EdgeKey(p.EdgeTypeName, p.NodeInId, p.NodeOutId),
                HasOutEdge p => new EdgeKey(p.EdgeTypeName, p.NodeInId, p.NodeOutId),
                HasInEdgeProp p => new EdgeKey(p.EdgeTypeName, p.NodeInId, p.NodeOutId),
                HasOutEdgeProp p => new EdgeKey(p.EdgeTypeName, p.NodeInId, p.NodeOutId),
                _ => throw new NotSupportedException(),
            };
        }

        private static _INodePut GetNodePut(INode? node)
        {
            return node == null ? NodePut.create_NotPut() : GraphDecisions.NodePutOf(node.Version.NodeVersion, node.DeletedAt != DateTime.MinValue);
        }

        private static _IEdgePut GetEdgePut(IEdge edge)
        {
            return GraphDecisions.EdgePutOf(edge.DeletedAt != DateTime.MinValue, edge.CreatedAt == edge.UpdatedAt);
        }

        private static int GetLimit(ConnectionArguments? connectionArguments)
        {
            if (connectionArguments == null)
            {
                return 1000;
            }

            return connectionArguments.First ?? connectionArguments.Last ?? throw new GraphlessDBOperationException("Expected First or Last");
        }

        private static bool GetScanIndexForward(ConnectionArguments? connectionArguments, bool orderDesc = false)
        {
            return GraphDecisions.ScansForward(connectionArguments?.Last != null, orderDesc);
        }

        // The cursors of the rows that were read, even if a node has since been deleted
        private static PageInfo ToPageInfo(RowPage page, ConnectionArguments? connectionArguments, ImmutableList<string> cursors)
        {
            var more = GraphDecisions.AddMore(More.create(false, false), connectionArguments?.Last == null, page.HasNextPage);
            return new PageInfo(
                more.dtor_next,
                more.dtor_previous,
                cursors.FirstOrDefault() ?? string.Empty,
                cursors.LastOrDefault() ?? string.Empty);
        }

        private CursorNode? GetCursorNode(ConnectionArguments? connectionArguments)
        {
            var cursor = connectionArguments?.After ?? connectionArguments?.Before;
            return cursor == null
                ? null
                : cursorSerializer.Deserialize(cursor).GetRootNodeOrDefault() ?? throw new NotSupportedException("Cursor type not supported");
        }

        private string ToCursor(RDFTriple row)
        {
            return cursorSerializer.Serialize(Cursor.Create(ToCursorNode(row)));
        }

        // The row is all that is needed to continue. The positions of each query, which used to be here too, are not.
        private static CursorNode ToCursorNode(RDFTriple value)
        {
            if (HasType.IsPredicate(value.Predicate))
            {
                return CursorNode.Empty with { HasType = new HasTypeCursor(value.Subject, value.Partition, []) };
            }

            if (HasProp.IsPredicate(value.Predicate))
            {
                return CursorNode.Empty with { HasProp = new HasPropCursor(value.Subject, HasProp.Parse(value.Predicate).PropertyValue, value.Partition, []) };
            }

            if (HasInEdge.IsPredicate(value.Predicate))
            {
                var predicate = HasInEdge.Parse(value.Predicate);
                return CursorNode.Empty with { HasInEdge = new HasInEdgeCursor(value.Subject, predicate.EdgeTypeName, predicate.NodeOutId) };
            }

            if (HasInEdgeProp.IsPredicate(value.Predicate))
            {
                var predicate = HasInEdgeProp.Parse(value.Predicate);
                return CursorNode.Empty with { HasInEdgeProp = new HasInEdgePropCursor(value.Subject, predicate.EdgeTypeName, predicate.NodeOutId, predicate.PropertyValue) };
            }

            if (HasOutEdge.IsPredicate(value.Predicate))
            {
                var predicate = HasOutEdge.Parse(value.Predicate);
                return CursorNode.Empty with { HasOutEdge = new HasOutEdgeCursor(value.Subject, predicate.EdgeTypeName, predicate.NodeInId) };
            }

            if (HasOutEdgeProp.IsPredicate(value.Predicate))
            {
                var predicate = HasOutEdgeProp.Parse(value.Predicate);
                return CursorNode.Empty with { HasOutEdgeProp = new HasOutEdgePropCursor(value.Subject, predicate.EdgeTypeName, predicate.NodeInId, predicate.PropertyValue) };
            }

            throw new NotSupportedException();
        }
    }
}
