/**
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
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using GraphlessDB.Domain.Graph;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Storage.Services.DynamoDB;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Storage.Services.Tests
{
    /// <summary>
    /// Makes the same random requests to <see cref="InMemoryRDFTripleStore"/> and to the DynamoDB store on DynamoDB
    /// Local, and checks that they respond alike. Skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.
    /// </summary>
    [TestClass]
    public sealed class RDFTripleStoreDynamoDBLocalTests
    {
        private const int Steps = 40;

        private static readonly string Table = $"graph-{Guid.NewGuid():N}";
        private static readonly ImmutableList<string> Predicates = ["p:B", "p:a", "p:a-1", "p:a_1", "p:c", "q:a"];

        private static AmazonDynamoDBClient? _client;

        public static IEnumerable<object[]> Seeds => Enumerable.Range(0, 10).Select(i => new object[] { i });

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext context)
        {
            _client = DynamoDBLocalGraphTable.TryCreateClient();
            if (_client != null)
            {
                await DynamoDBLocalGraphTable.CreateAsync(_client, Table);
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (_client != null)
            {
                await _client.DeleteTableAsync(Table);
                _client.Dispose();
            }
        }

        [TestMethod]
        [DynamicData(nameof(Seeds))]
        public async Task InMemoryStoreBehavesLikeDynamoDBAsync(int seed)
        {
            if (_client == null)
            {
                Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
            }

            await using var provider = new ServiceCollection()
                .AddOptions()
                .AddDynamoDBTransactionsWithDefaultStorage()
                .AddSingleton<IAmazonDynamoDB>(_client)
                .BuildServiceProvider();
            await using var scope = provider.CreateAsyncScope();

            var dynamoDB = new AmazonDynamoDBRDFTripleStore(
                scope.ServiceProvider.GetRequiredService<IOptionsSnapshot<RDFTripleStoreOptions>>(),
                scope.ServiceProvider.GetRequiredService<IAmazonDynamoDBWithTransactions>(),
                new AmazonDynamoDBRDFTripleItemService(),
                new InMemoryRDFTripleStoreConsumedCapacity(),
                NullLogger<AmazonDynamoDBRDFTripleStore>.Instance);

            var options = Options.Create(new GraphOptions { TableName = Table, GraphName = "graph", PartitionCount = 1 });
            var inMemory = new InMemoryRDFTripleStore(options, new InMemoryRDFEventReader(options));

#pragma warning disable CA5394 // Not used for security
            var random = new Random(seed);
            var log = new List<string>();
            var run = Guid.NewGuid().ToString("N");
            var subjects = Enumerable.Range(0, 3).Select(i => $"{run}-{i}").ToImmutableList();
            var partitions = Enumerable.Range(0, 2).Select(i => $"{run}-{i}").ToImmutableList();

            for (var step = 0; step < Steps; step++)
            {
                var write = new WriteRDFTriplesRequest(
                    Guid.NewGuid().ToString(),
                    false,
                    Enumerable
                        .Range(0, random.Next(1, 4))
                        .Select(_ => new RDFTripleKey(Pick([.. subjects]), Pick([.. Predicates])))
                        .Distinct()
                        .Select(RandomWrite)
                        .ToImmutableList());
                await CompareAsync($"{write.Items.Count} writes: {string.Join("; ", write.Items)}", async store =>
                {
                    await store.WriteRDFTriplesAsync(write, CancellationToken.None);
                    return "written";
                });

                var keys = subjects.SelectMany(s => Predicates.Select(p => new RDFTripleKey(s, p))).ToImmutableList();
                await CompareAsync("get all", async store => string.Join("; ", (await store
                    .GetRDFTriplesAsync(new GetRDFTriplesRequest(Table, keys, true), CancellationToken.None)).Items));

                var prefix = Pick("p:", "p:a", "p:a-1", "p:c", "p:z", "q:", "a");
                var limit = random.Next(1, 5);
                var forward = random.Next(2) == 0;

                var subject = Pick([.. subjects]);
                var subjectStart = random.Next(3) == 0 ? new RDFTripleKey(subject, Pick([.. Predicates, "p:aa"])) : null;
                await CompareAsync($"subject query {prefix} {limit} {forward} {subjectStart}", store => PagesAsync(
                    subjectStart,
                    start => store.QueryRDFTriplesAsync(
                        new QueryRDFTriplesRequest(Table, subject, prefix, start, forward, limit, true, false), CancellationToken.None),
                    last => last.AsKey(),
                    withOrderOfTies: true));

                var partition = Pick([.. partitions]);
                await CompareAsync($"partition query {prefix} {limit} {forward}", store => PagesAsync(
                    null,
                    start => store.QueryRDFTriplesByPartitionAndPredicateAsync(
                        new QueryRDFTriplesByPartitionAndPredicateRequest(Table, partition, prefix, start, forward, limit, false, false), CancellationToken.None),
                    last => new RDFTripleKeyWithPartition(last.Subject, last.Predicate, last.Partition),
                    withOrderOfTies: false));
            }

            WriteRDFTriple RandomWrite(RDFTripleKey key)
            {
                var condition = new VersionDetailCondition(
                    random.Next(4) == 0 ? random.Next(2) : null,
                    random.Next(4) == 0 ? random.Next(2) : null);
                var item = new RDFTriple(
                    key.Subject,
                    key.Predicate,
                    Pick("x", "y"),
                    random.Next(100).ToString(CultureInfo.InvariantCulture),
                    Pick([.. partitions]),
                    random.Next(5) == 0 ? null : new VersionDetail(random.Next(2), random.Next(2)));

                return random.Next(8) switch
                {
                    < 4 => WriteRDFTriple.Create(new AddRDFTriple(Table, item)),
                    4 => WriteRDFTriple.Create(new UpdateRDFTriple(Table, item, condition)),
                    5 => WriteRDFTriple.Create(new DeleteRDFTriple(Table, key, condition)),
                    6 => WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion(Table, key, condition)),
                    _ => WriteRDFTriple.Create(new CheckRDFTripleVersion(Table, key, condition)),
                };
            }

            string Pick(params string[] values)
            {
                return values[random.Next(values.Length)];
            }
#pragma warning restore CA5394

            async Task CompareAsync(string request, Func<IRDFTripleStore<StoreType.Data>, Task<string>> call)
            {
                var expected = await OutcomeAsync(() => call(dynamoDB));
                var actual = await OutcomeAsync(() => call(inMemory));
                log.Add($"{request} => {expected}".Replace(run, string.Empty, StringComparison.Ordinal));
                Assert.AreEqual(
                    expected.Replace(run, string.Empty, StringComparison.Ordinal),
                    actual.Replace(run, string.Empty, StringComparison.Ordinal),
                    $"\n{string.Join("\n", log.TakeLast(4))}");
            }
        }

        // The type of exception matters only for concurrency, as that is what callers retry
        private static async Task<string> OutcomeAsync(Func<Task<string>> call)
        {
            try
            {
                return await call();
            }
            catch (GraphlessDBConcurrencyException)
            {
                return "concurrency error";
            }
            catch (Exception ex) when (ex is GraphlessDBOperationException or AmazonDynamoDBException)
            {
                return "invalid request";
            }
            catch (Exception ex) when (ex is not AssertFailedException)
            {
                return $"unexpected {ex.GetType().Name}: {ex.Message}";
            }
        }

        // Reads every page. DynamoDB does not define the order of index entries that have the same key.
        private static async Task<string> PagesAsync<TKey>(
            TKey? start,
            Func<TKey?, Task<QueryRDFTriplesResponse>> query,
            Func<RDFTriple, TKey> toKey,
            bool withOrderOfTies)
            where TKey : class
        {
            var pages = new List<ImmutableList<RDFTriple>>();
            for (var hasNextPage = true; hasNextPage;)
            {
                var response = await query(start);
                pages.Add(response.Items);
                hasNextPage = response.HasNextPage;
                start = hasNextPage ? toKey(response.Items[^1]) : null;
            }

            var order = string.Join(" | ", pages.Select(p => string.Join(",", p.Select(t => t.Predicate))));
            var items = pages.SelectMany(p => p);
            return $"{order} : {string.Join("; ", withOrderOfTies ? items : items.OrderBy(t => t.Predicate, StringComparer.Ordinal).ThenBy(t => t.Subject, StringComparer.Ordinal))}";
        }
    }
}
