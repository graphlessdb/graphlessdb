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
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.FileBased;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Storage.Tests
{
    /// <summary>
    /// What the in-memory and the file store do alike: the text of requests, and the events of writes.
    /// </summary>
    [TestClass]
    public sealed class LocalStoreTests
    {
        private const string Table = "t";
        private const string Bad = "\ud800";
        private const string Good = "\ufffd";

        private static readonly IOptions<GraphOptions> s_graph = Options.Create(new GraphOptions { TableName = Table, GraphName = "g", PartitionCount = 1 });

        private string _folder = "";

        [TestInitialize]
        public void MakeFolder()
        {
            _folder = Directory.CreateTempSubdirectory().FullName;
        }

        [TestCleanup]
        public void RemoveFolder()
        {
            Directory.Delete(_folder, true);
        }

        private FileBasedRDFTripleStore FileStore(IFileBasedRDFEventReader reader)
        {
            return new(s_graph, Options.Create(new FileBasedRDFTripleStoreOptions { StoragePath = _folder }), reader);
        }

        private static RDFTriple Item(string subject, string predicate, string value = "", string partition = "0", int version = 0)
        {
            return new(subject, predicate, "", value, partition, new VersionDetail(version, 0));
        }

        private static WriteRDFTriplesRequest Write(params WriteRDFTriple[] items)
        {
            return new("", false, [.. items]);
        }

        private static WriteRDFTriple Add(RDFTriple item)
        {
            return WriteRDFTriple.Create(new AddRDFTriple(Table, item));
        }

        private static WriteRDFTriple Update(RDFTriple item)
        {
            return WriteRDFTriple.Create(new UpdateRDFTriple(Table, item, VersionDetailCondition.None));
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task HalfCharactersAreReplacedInEveryRequest(bool isFile)
        {
            using var memory = new InMemoryRDFEventReader(s_graph);
            using var file = new FileBasedRDFEventReader(s_graph);
            IRDFTripleStore store = isFile ? FileStore(file) : new InMemoryRDFTripleStore(s_graph, memory);
            var type = $"g#{HasType.Name}#";
            await store.WriteRDFTriplesAsync(Write(Add(Item(Bad, type + Bad, Bad, Bad))), default);
            var expected = Item(Good, type + Good, Good, Good);

            // As it is given to those who handle its event, and as it is read
            Assert.AreEqual(expected, (isFile ? file.DequeueRDFTripleEvents() : memory.DequeueRDFTripleEvents()).Single());
            Assert.AreEqual(expected, (await store.GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, [new RDFTripleKey(Bad, type + Bad)], false), default)).Items.Single());
            Assert.AreEqual(expected, (await store.QueryRDFTriplesAsync(new QueryRDFTriplesRequest(Table, Bad, type + Bad, null, true, 9, false, false), default)).Items.Single());
            Assert.AreEqual(expected, (await store.QueryRDFTriplesByPartitionAndPredicateAsync(
                new QueryRDFTriplesByPartitionAndPredicateRequest(Table, Bad, type + Bad, null, true, 9, false, false), default)).Items.Single());
            Assert.AreEqual(0, (await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, new RDFTripleKey(Bad, type + Bad), 9, false, false), default)).Items.Count);
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task OnlyWhatIsAddedOrUpdatedHasAnEvent(bool isFile)
        {
            var events = new List<string>();
            IRDFTripleStore store = isFile
                ? FileStore(Proxy.Create<IFileBasedRDFEventReader>((method, args) => Log(method, (RDFTriple)args[0]!)))
                : new InMemoryRDFTripleStore(s_graph, Proxy.Create<IInMemoryRDFEventReader>((method, args) => Log(method, (RDFTriple)args[0]!)));
            object? Log(MethodInfo method, RDFTriple item)
            {
                events.Add($"{method.Name[^5..]} {item.Subject}");
                return null;
            }

            await store.WriteRDFTriplesAsync(Write(Add(Item("a", "p")), Add(Item("b", "p"))), default);
            await store.WriteRDFTriplesAsync(Write(
                Update(Item("b", "p", "x")),
                WriteRDFTriple.Create(new DeleteRDFTriple(Table, new RDFTripleKey("a", "p"), VersionDetailCondition.None)),
                Add(Item("c", "p"))), default);
            Assert.AreEqual("Added a, Added b, dated b, Added c", string.Join(", ", events));
        }

        [TestMethod]
        public async Task ReadsThatAreNotConsistentAreAsManyWritesBehindAsIsSet()
        {
            using var reader = new InMemoryRDFEventReader(s_graph);
            foreach (var behind in new[] { 0, 1, 3 })
            {
                var store = new InMemoryRDFTripleStore(s_graph, reader, Options.Create(new InMemoryRDFTripleStoreOptions { WritesBehind = behind }));
                for (var i = 1; i <= 6; i++)
                {
                    await store.WriteRDFTriplesAsync(Write(Add(Item($"{i}", "p"))), default);
                    async Task<int> CountAsync(bool isConsistent)
                    {
                        return (await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, null, 99, isConsistent, false), default)).Items.Count;
                    }

                    Assert.AreEqual(i, await CountAsync(true));
                    Assert.AreEqual(Math.Max(0, i - behind), await CountAsync(false));
                }
            }
        }

        [TestMethod]
        public async Task EmptyLinesAreLeftOutAndDamagedLinesAreErrors()
        {
            using var reader = new FileBasedRDFEventReader(s_graph);
            var store = FileStore(reader);
            Task<ScanRDFTriplesResponse> ScanAsync()
            {
                return store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(Table, null, 9, false, false), default);
            }

            var path = Path.Combine(_folder, "data", "partition-0.jsonl");
            await store.WriteRDFTriplesAsync(Write(Add(Item("a", "p"))), default);
            var line = (await File.ReadAllLinesAsync(path)).Single();

            File.WriteAllLines(path, ["", line, " "]);
            Assert.AreEqual(Item("a", "p"), (await ScanAsync()).Items.Single());
            foreach (var damaged in new[] { "{", "null", "{}", line.Replace("\"Subject\":\"a\"", "\"Subject\":null", StringComparison.Ordinal), line.Replace("\"Partition\":\"0\"", "\"Partition\":null", StringComparison.Ordinal) })
            {
                File.WriteAllLines(path, [line, "", damaged]);
                var error = await Assert.ThrowsExceptionAsync<GraphlessDBOperationException>(ScanAsync);
                Assert.AreEqual($"Line 3 of {path} cannot be read. Correct or remove it to continue.", error.Message);
            }
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task EventsOfNodesOfTheGraphAreKeptInOrder(bool isFile)
        {
            var memory = new InMemoryRDFEventReader(s_graph);
            var file = new FileBasedRDFEventReader(s_graph);
            Action<RDFTriple> add = isFile ? file.OnRDFTripleAdded : memory.OnRDFTripleAdded;
            Action<RDFTriple> update = isFile ? file.OnRDFTripleUpdated : memory.OnRDFTripleUpdated;
            Func<ImmutableList<RDFTriple>> take = isFile ? file.DequeueRDFTripleEvents : memory.DequeueRDFTripleEvents;
            Action<ImmutableList<RDFTriple>> giveBack = isFile ? file.ReturnRDFTripleEvents : memory.ReturnRDFTripleEvents;
            static string Show(ImmutableList<RDFTriple> items)
            {
                return string.Join(" ", items.Select(i => i.Subject));
            }

            var type = new HasType("g", "User", "a").ToString();
            add(Item("a", type));
            update(Item("b", type));
            foreach (var other in new[] { $"h#{HasType.Name}#User", "g#blob#User#1" })
            {
                add(Item("x", other));
                update(Item("y", other));
            }

            var taken = take();
            Assert.AreEqual("a b", Show(taken));
            update(Item("c", type));
            add(Item("d", type));
            giveBack(taken);
            Assert.AreEqual("a b c d", Show(take()));
            Assert.AreEqual("", Show(take()));

            var turns = isFile ? file.Turns : memory.Turns;
            memory.Dispose();
            file.Dispose();
            await Assert.ThrowsExceptionAsync<ObjectDisposedException>(() => turns.RunAsync(() => Task.CompletedTask, default));
        }

        [TestMethod]
        [DataRow(false)]
        [DataRow(true)]
        public async Task EventsAreHandledUntilItIsCancelled(bool isFile)
        {
            using var source = new CancellationTokenSource();
            using var memory = new InMemoryRDFEventReader(s_graph);
            using var file = new FileBasedRDFEventReader(s_graph);
            var (made, requests, handled) = (new List<RDFTriple>(), new List<GetRDFTriplesRequest>(), 0);
            var type = new HasType("g", "User", "a").ToString();
            var old = Item("a", new HasBlob("g", "User", 4).ToString(), "old", version: 9) with { VersionDetail = null };
            var settings = Proxy.Create<IGraphSettingsService>((_, _) => new GraphSettings(Table, "g", 1, "", ""));
            var handler = Proxy.Create<IGraphEventService>((_, _) =>
            {
                if (++handled == 2)
                {
                    source.Cancel();
                }

                return Task.CompletedTask;
            });
            var factory = Proxy.Create<IRDFTripleFactory>((_, args) =>
            {
                made.Add((RDFTriple)args[0]!);
                return null;
            });
            var store = Proxy.Create<IRDFTripleStore>((_, args) =>
            {
                requests.Add((GetRDFTriplesRequest)args[0]!);
                return Task.FromResult(new GetRDFTriplesResponse([old], RDFTripleStoreConsumedCapacity.None()));
            });
            var process = isFile
                ? (Func<CancellationToken, Task>)new FileBasedNodeEventProcessor(settings, handler, file, factory, store).ProcessFileBasedNodeEventsAsync
                : new InMemoryNodeEventProcessor(settings, handler, memory, factory, store).ProcessInMemoryNodeEventsAsync;
            Action<RDFTriple> update = isFile ? file.OnRDFTripleUpdated : memory.OnRDFTripleUpdated;

            var changed = Item("a", type, "new", version: 5);
            update(changed);
            await process(source.Token);
            Assert.AreEqual(1, handled);

            // The version before it is read consistently, and has no version of its edges
            var request = requests.Single();
            Assert.AreEqual((Table, true, new RDFTripleKey("a", new HasBlob("g", "User", 4).ToString())), (request.TableName, request.ConsistentRead, request.Keys.Single()));
            Assert.AreEqual(2, made.Count);
            Assert.AreEqual(changed, made[0]);
            Assert.AreEqual(old with { VersionDetail = new VersionDetail(4, 0) }, made[1]);

            update(changed);
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => process(source.Token));
            Assert.AreEqual(2, handled);
        }

#pragma warning disable CA1852 // Reason: DispatchProxy makes a subclass at run time.
        private class Proxy : DispatchProxy
#pragma warning restore CA1852
        {
            private Func<MethodInfo, object?[], object?> _onCall = (_, _) => null;

            public static T Create<[System.Diagnostics.CodeAnalysis.DynamicallyAccessedMembers(System.Diagnostics.CodeAnalysis.DynamicallyAccessedMemberTypes.All)] T>(
                Func<MethodInfo, object?[], object?> onCall)
                where T : class
            {
                var proxy = Create<T, Proxy>();
                ((Proxy)(object)proxy)._onCall = onCall;
                return proxy;
            }

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                return targetMethod!.Name == "get_Turns" ? new OneAtATime() : _onCall(targetMethod, args!);
            }
        }
    }
}
