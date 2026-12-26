/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;

namespace GraphlessDB.Storage.Services.FileBased
{
    internal sealed class FileBasedNodeEventProcessor(
        IGraphSettingsService graphOptionsProvider,
        IGraphEventService nodeEventService,
        IFileBasedRDFEventReader rdfEventHandler,
        IRDFTripleFactory rdfTripleFactory,
        IRDFTripleStore rdfTripleStore) : IFileBasedNodeEventProcessor
    {
        public Task ProcessFileBasedNodeEventsAsync(CancellationToken cancellationToken)
        {
            return rdfEventHandler.Turns.RunAsync(() => ProcessAsync(cancellationToken), cancellationToken);
        }

        private async Task ProcessAsync(CancellationToken cancellationToken)
        {
            var options = graphOptionsProvider.GetGraphSettings();
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();

                var rdfTriples = rdfEventHandler.DequeueRDFTripleEvents();
                if (rdfTriples.IsEmpty)
                {
                    return;
                }

                while (!rdfTriples.IsEmpty)
                {
                    try
                    {
                        await ProcessNodeEventAsync(rdfTriples[0], options, cancellationToken).ConfigureAwait(false);
                    }
                    catch
                    {
                        // This one, and those after it, are tried again next time
                        rdfEventHandler.ReturnRDFTripleEvents(rdfTriples);
                        throw;
                    }

                    rdfTriples = rdfTriples.RemoveAt(0);
                }
            }
        }

        private async Task ProcessNodeEventAsync(RDFTriple rdfTriple, GraphSettings options, CancellationToken cancellationToken)
        {
            if (rdfTriple.Predicate.StartsWith(HasType.ByGraphName(options.GraphName), StringComparison.Ordinal))
            {
                if (rdfTriple.VersionDetail == null)
                {
                    throw new GraphlessDBOperationException("Expected VersionDetail");
                }

                var isNew = rdfTriple.VersionDetail.NodeVersion == 0;
                if (isNew)
                {
                    var node = rdfTripleFactory.GetNode(rdfTriple);
                    await nodeEventService.OnNodeEventAsync(new NodeEvent(node, null), cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    var node = rdfTripleFactory.GetNode(rdfTriple);
                    var predicate = HasType.Parse(rdfTriple.Predicate);
                    var oldNodes = await rdfTripleStore.GetRDFTriplesAsync(
                        new GetRDFTriplesRequest(
                            options.TableName,
                            [new RDFTripleKey(rdfTriple.Subject, new HasBlob(predicate.GraphName, predicate.TypeName, rdfTriple.VersionDetail.NodeVersion - 1).ToString())],
                            true), cancellationToken).ConfigureAwait(false);

                    var oldNode = oldNodes
                        .Items
                        .Select(r => AsVersionedNode(r ?? throw new GraphlessDBOperationException("Expected RDFTriple")))
                        .Single();

                    await nodeEventService.OnNodeEventAsync(new NodeEvent(node, oldNode), cancellationToken).ConfigureAwait(false);
                }
            }
        }

        private INode AsVersionedNode(RDFTriple value)
        {
            var predicate = HasBlob.Parse(value.Predicate);
            var versionDetail = new VersionDetail(predicate.Version, 0);
            var rdfTriple = new RDFTriple(value.Subject, value.Predicate, value.IndexedObject, value.Object, value.Partition, versionDetail);
            return rdfTripleFactory.GetNode(rdfTriple);
        }
    }
}
