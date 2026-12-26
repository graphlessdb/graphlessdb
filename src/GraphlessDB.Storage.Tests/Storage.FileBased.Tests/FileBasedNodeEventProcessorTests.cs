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
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.FileBased;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Storage.FileBased.Tests
{
    [TestClass]
    public sealed class FileBasedNodeEventProcessorTests
    {
        private const string TableName = "TestTable";
        private const string GraphName = "TestGraph";
        private const string TypeName = "TestType";

        private sealed class MockGraphSettingsService(GraphSettings settings) : IGraphSettingsService
        {
            private readonly GraphSettings _settings = settings;

            public GraphSettings GetGraphSettings()
            {
                return _settings;
            }
        }

        private sealed class MockGraphEventService : IGraphEventService
        {
            public List<NodeEvent> NodeEvents { get; } = [];
            public List<CancellationToken> CancellationTokens { get; } = [];

            public Task OnNodeEventAsync(NodeEvent nodeEvent, CancellationToken cancellationToken)
            {
                NodeEvents.Add(nodeEvent);
                CancellationTokens.Add(cancellationToken);
                return Task.CompletedTask;
            }
        }

        private sealed class MockFileBasedRDFEventReader(Queue<ImmutableList<RDFTriple>> queue) : IFileBasedRDFEventReader
        {
            private readonly Queue<ImmutableList<RDFTriple>> _queue = queue;

            public OneAtATime Turns { get; } = new();

            public void OnRDFTripleAdded(RDFTriple value)
            {
                // Not used in these tests
            }

            public void OnRDFTripleUpdated(RDFTriple value)
            {
                // Not used in these tests
            }

            public ImmutableList<RDFTriple> DequeueRDFTripleEvents()
            {
                return _queue.Count > 0 ? _queue.Dequeue() : [];
            }

            public void ReturnRDFTripleEvents(ImmutableList<RDFTriple> values)
            {
                // Not used in these tests
            }
        }

        private sealed class MockRDFTripleFactory : IRDFTripleFactory
        {
            private readonly Dictionary<RDFTriple, INode> _nodes = [];

            public void AddNode(RDFTriple triple, INode node)
            {
                _nodes[triple] = node;
            }

            public INode GetNode(RDFTriple rdfTriple)
            {
                if (_nodes.TryGetValue(rdfTriple, out var node))
                {
                    return node;
                }

                foreach (var kvp in _nodes)
                {
                    if (kvp.Key.Subject == rdfTriple.Subject && kvp.Key.Predicate == rdfTriple.Predicate)
                    {
                        return kvp.Value;
                    }
                }

                throw new InvalidOperationException($"Node not found for triple: {rdfTriple.Subject}, {rdfTriple.Predicate}");
            }

            public IEdge GetEdge(RDFTriple item)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasType(INode node)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasBlob(INode node)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasProp(INode node, string propertyName, string propertyValue)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasInEdge(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasInEdgeProp(IEdge edge, string propertyName, string propertyValue)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasOutEdge(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HasOutEdgeProp(IEdge edge, string propertyName, string propertyValue)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HadInEdge(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public RDFTriple HadOutEdge(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public RDFTriple GetHasTypeRDFTriple(INode node)
            {
                throw new NotImplementedException();
            }

            public RDFTriple GetHasBlobRDFTriple(INode node)
            {
                throw new NotImplementedException();
            }

            public ImmutableList<RDFTriple> GetHasEdgeRDFTriples(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public ImmutableList<RDFTriple> GetHasEdgePropRDFTriples(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public ImmutableList<RDFTriple> GetHadEdgeRDFTriples(IEdge edge)
            {
                throw new NotImplementedException();
            }

            public ImmutableList<RDFTriple> GetHasPropRDFTriples(INode node)
            {
                throw new NotImplementedException();
            }
        }

        private sealed class MockRDFTripleStore : IRDFTripleStore
        {
            private readonly Dictionary<string, GetRDFTriplesResponse> _responses = [];
            public List<GetRDFTriplesRequest> GetRequests { get; } = [];
            public List<CancellationToken> GetCancellationTokens { get; } = [];

            public void AddResponse(string key, GetRDFTriplesResponse response)
            {
                _responses[key] = response;
            }

            public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(GetRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                GetRequests.Add(request);
                GetCancellationTokens.Add(cancellationToken);

                if (request.Keys.Count > 0)
                {
                    var key = request.Keys[0].Predicate;
                    if (_responses.TryGetValue(key, out var response))
                    {
                        return Task.FromResult(response);
                    }
                }

                return Task.FromResult(new GetRDFTriplesResponse([], RDFTripleStoreConsumedCapacity.None()));
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(WriteRDFTriplesRequest request, CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }

            public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
            {
                throw new NotImplementedException();
            }
        }

        private sealed record MockNode(string Id, VersionDetail Version, DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt)
            : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt)
        {
            public MockNode(string id) : this(id, new VersionDetail(0, 0), DateTime.UtcNow, DateTime.UtcNow, DateTime.MaxValue)
            {
            }
        }

        private static FileBasedNodeEventProcessor CreateProcessor(
            MockGraphSettingsService graphSettingsService,
            MockGraphEventService graphEventService,
            MockFileBasedRDFEventReader rdfEventReader,
            MockRDFTripleFactory rdfTripleFactory,
            MockRDFTripleStore rdfTripleStore)
        {
            return new FileBasedNodeEventProcessor(
                graphSettingsService,
                graphEventService,
                rdfEventReader,
                rdfTripleFactory,
                rdfTripleStore);
        }

        [TestMethod]
        public async Task Bug89EventsAreNotLostWhenAHandlerFails()
        {
            var graphEventService = new FailingOnceGraphEventService("node2");
            var rdfTripleFactory = new MockRDFTripleFactory();
            var reader = new FileBasedRDFEventReader(Options.Create(new GraphOptions { GraphName = GraphName }));
            void Add(string id)
            {
                var item = new RDFTriple(id, new HasType(GraphName, TypeName, id).ToString(), "indexedObject", "object", "0", new VersionDetail(0, 0));
                rdfTripleFactory.AddNode(item, new MockNode(id));
                reader.OnRDFTripleAdded(item);
            }

            Add("node1");
            Add("node2");
            Add("node3");
            var processor = new FileBasedNodeEventProcessor(
                new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj")),
                graphEventService,
                reader,
                rdfTripleFactory,
                new MockRDFTripleStore());

            await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None));
            Add("node4");
            await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);

            Assert.AreEqual("node1,node2,node3,node4", string.Join(",", graphEventService.Ids));
        }

        // The handler waits for the first event until another call has had time to handle the second
        [TestMethod]
        public async Task Bug132EventsAreHandledInOrderByCallsAtOnce()
        {
            var handling = new TaskCompletionSource();
            var ids = new List<string>();
            var graphEventService = new CallbackGraphEventService(async id =>
            {
                if (id == "node1")
                {
                    await handling.Task;
                }

                ids.Add(id);
            });
            var (add, createProcessor) = CreateWithReader(graphEventService);
            add("node1");
            var first = createProcessor().ProcessFileBasedNodeEventsAsync(CancellationToken.None);
            add("node2");
            var second = createProcessor().ProcessFileBasedNodeEventsAsync(CancellationToken.None);
            Assert.IsFalse(second.IsCompleted, "The first event has not been handled");

            handling.SetResult();
            await Task.WhenAll(first, second);
            Assert.AreEqual("node1,node2", string.Join(",", ids));
        }

        [TestMethod]
        [Timeout(10000)]
        public async Task Bug132HandlerCanAskForEventsToBeHandled()
        {
            var ids = new List<string>();
            Func<Task>? process = null;
            Action<string>? add = null;
            var graphEventService = new CallbackGraphEventService(async id =>
            {
                if (id == "node1")
                {
                    add!("node3");
                    await process!();
                }

                ids.Add(id);
            });
            var (addEvent, createProcessor) = CreateWithReader(graphEventService);
            add = addEvent;
            process = () => createProcessor().ProcessFileBasedNodeEventsAsync(CancellationToken.None);
            add("node1");
            add("node2");
            await process();
            Assert.AreEqual("node1,node2,node3", string.Join(",", ids));
        }

        private static (Action<string> Add, Func<FileBasedNodeEventProcessor> CreateProcessor) CreateWithReader(IGraphEventService graphEventService)
        {
            var rdfTripleFactory = new MockRDFTripleFactory();
            var reader = new FileBasedRDFEventReader(Options.Create(new GraphOptions { GraphName = GraphName }));
            void Add(string id)
            {
                var item = new RDFTriple(id, new HasType(GraphName, TypeName, id).ToString(), "indexedObject", "object", "0", new VersionDetail(0, 0));
                rdfTripleFactory.AddNode(item, new MockNode(id));
                reader.OnRDFTripleAdded(item);
            }

            return (Add, () => new FileBasedNodeEventProcessor(
                new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj")),
                graphEventService,
                reader,
                rdfTripleFactory,
                new MockRDFTripleStore()));
        }

        private sealed class CallbackGraphEventService(Func<string, Task> onEvent) : IGraphEventService
        {
            public Task OnNodeEventAsync(NodeEvent nodeEvent, CancellationToken cancellationToken)
            {
                return onEvent((nodeEvent.New ?? throw new ArgumentException("A new node was expected", nameof(nodeEvent))).Id);
            }
        }

        private sealed class FailingOnceGraphEventService(string failingId) : IGraphEventService
        {
            private bool _hasFailed;

            public List<string> Ids { get; } = [];

            public Task OnNodeEventAsync(NodeEvent nodeEvent, CancellationToken cancellationToken)
            {
                var id = (nodeEvent.New ?? throw new ArgumentException("A new node was expected", nameof(nodeEvent))).Id;
                if (id == failingId && !_hasFailed)
                {
                    _hasFailed = true;
                    throw new InvalidOperationException();
                }

                Ids.Add(id);
                return Task.CompletedTask;
            }
        }

        [TestMethod]
        public async Task ProcessFileBasedNodeEventsAsyncReturnsImmediatelyWhenQueueIsEmpty()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var queue = new Queue<ImmutableList<RDFTriple>>();
            queue.Enqueue([]);
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);

            Assert.AreEqual(0, graphEventService.NodeEvents.Count);
        }

        [TestMethod]
        public async Task ProcessFileBasedNodeEventsAsyncProcessesNewNode()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var subject = "node1";
            var predicate = HasType.ByGraphName(GraphName) + TypeName + "#" + subject;
            var versionDetail = new VersionDetail(0, 0);
            var rdfTriple = new RDFTriple(subject, predicate, "indexedObject", "object", "0", versionDetail);
            var node = new MockNode(subject);

            var queue = new Queue<ImmutableList<RDFTriple>>();
            queue.Enqueue([rdfTriple]);
            queue.Enqueue([]);
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);

            rdfTripleFactory.AddNode(rdfTriple, node);

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);

            Assert.AreEqual(1, graphEventService.NodeEvents.Count);
            Assert.AreEqual(node, graphEventService.NodeEvents[0].New);
            Assert.IsNull(graphEventService.NodeEvents[0].Old);
        }

        [TestMethod]
        public async Task ProcessFileBasedNodeEventsAsyncProcessesUpdatedNode()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var subject = "node1";
            var predicate = HasType.ByGraphName(GraphName) + TypeName + "#" + subject;
            var versionDetail = new VersionDetail(1, 0);
            var rdfTriple = new RDFTriple(subject, predicate, "indexedObject", "object", "0", versionDetail);
            var node = new MockNode(subject);
            var oldNode = new MockNode(subject + "_old");

            var oldPredicate = new HasBlob(GraphName, TypeName, 0).ToString();
            var oldRdfTriple = new RDFTriple(subject, oldPredicate, "oldIndexed", "oldObject", "0", new VersionDetail(0, 0));

            var queue = new Queue<ImmutableList<RDFTriple>>();
            queue.Enqueue([rdfTriple]);
            queue.Enqueue([]);
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);

            rdfTripleFactory.AddNode(rdfTriple, node);
            rdfTripleFactory.AddNode(oldRdfTriple, oldNode);

            rdfTripleStore.AddResponse(oldPredicate, new GetRDFTriplesResponse([oldRdfTriple], RDFTripleStoreConsumedCapacity.None()));

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);

            Assert.AreEqual(1, graphEventService.NodeEvents.Count);
            Assert.AreEqual(node, graphEventService.NodeEvents[0].New);
            Assert.AreEqual(oldNode, graphEventService.NodeEvents[0].Old);
        }

        [TestMethod]
        public async Task ProcessFileBasedNodeEventsAsyncThrowsWhenVersionDetailIsNull()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var subject = "node1";
            var predicate = HasType.ByGraphName(GraphName) + TypeName + "#" + subject;
            var rdfTriple = new RDFTriple(subject, predicate, "indexedObject", "object", "0", null);

            var queue = new Queue<ImmutableList<RDFTriple>>();
            queue.Enqueue([rdfTriple]);
            queue.Enqueue([]);
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(async () =>
            {
                await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);
            });
        }

        [TestMethod]
        public async Task ProcessFileBasedNodeEventsAsyncIgnoresNonHasTypeTriples()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var subject = "node1";
            var predicate = "SomeOtherPredicate";
            var versionDetail = new VersionDetail(0, 0);
            var rdfTriple = new RDFTriple(subject, predicate, "indexedObject", "object", "0", versionDetail);

            var queue = new Queue<ImmutableList<RDFTriple>>();
            queue.Enqueue([rdfTriple]);
            queue.Enqueue([]);
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);

            Assert.AreEqual(0, graphEventService.NodeEvents.Count);
        }

        [TestMethod]
        public async Task ProcessFileBasedNodeEventsAsyncProcessesMultipleEvents()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var subject1 = "node1";
            var predicate1 = HasType.ByGraphName(GraphName) + TypeName + "#" + subject1;
            var versionDetail1 = new VersionDetail(0, 0);
            var rdfTriple1 = new RDFTriple(subject1, predicate1, "indexedObject1", "object1", "0", versionDetail1);
            var node1 = new MockNode(subject1);

            var subject2 = "node2";
            var predicate2 = HasType.ByGraphName(GraphName) + TypeName + "#" + subject2;
            var versionDetail2 = new VersionDetail(0, 0);
            var rdfTriple2 = new RDFTriple(subject2, predicate2, "indexedObject2", "object2", "0", versionDetail2);
            var node2 = new MockNode(subject2);

            var queue = new Queue<ImmutableList<RDFTriple>>();
            queue.Enqueue(ImmutableList.Create(rdfTriple1, rdfTriple2));
            queue.Enqueue([]);
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);

            rdfTripleFactory.AddNode(rdfTriple1, node1);
            rdfTripleFactory.AddNode(rdfTriple2, node2);

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            await processor.ProcessFileBasedNodeEventsAsync(CancellationToken.None);

            Assert.AreEqual(2, graphEventService.NodeEvents.Count);
            Assert.AreEqual(node1, graphEventService.NodeEvents[0].New);
            Assert.AreEqual(node2, graphEventService.NodeEvents[1].New);
        }

        [TestMethod]
        public void ProcessFileBasedNodeEventsAsyncRespectsCancellationToken()
        {
            var graphSettings = new MockGraphSettingsService(new GraphSettings(TableName, GraphName, 1, "byPred", "byObj"));
            var graphEventService = new MockGraphEventService();
            var queue = new Queue<ImmutableList<RDFTriple>>();
            var rdfEventReader = new MockFileBasedRDFEventReader(queue);
            var rdfTripleFactory = new MockRDFTripleFactory();
            var rdfTripleStore = new MockRDFTripleStore();

            var processor = CreateProcessor(graphSettings, graphEventService, rdfEventReader, rdfTripleFactory, rdfTripleStore);

            var cts = new CancellationTokenSource();
            cts.Cancel();

            Assert.ThrowsExceptionAsync<OperationCanceledException>(async () =>
            {
                await processor.ProcessFileBasedNodeEventsAsync(cts.Token);
            });
        }
    }
}
