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
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Makes the same random requests to two stores, and checks that they respond alike.
    /// </summary>
    internal static class StoreComparison
    {
        private const int Steps = 40;

        private static readonly ImmutableList<string> Predicates = ["p:B", "p:a", "p:a-1", "p:a_1", "p:c", "q:a"];

#pragma warning disable CA5394 // Not used for security
        // The table may hold the items of other runs, so scans are compared only if it does not
        public static async Task RunAsync(IRDFTripleStore expectedStore, IRDFTripleStore actualStore, string table, int seed, bool withScans)
        {
            var random = new Random(seed);
            var log = new List<string>();
            var run = Guid.NewGuid().ToString("N");
            var subjects = Enumerable.Range(0, 3).Select(i => $"{run}-{i}").ToImmutableList();
            var partitions = Enumerable.Range(0, 2).Select(i => $"{run}-{i}").ToImmutableList();

            for (var step = 0; step < Steps; step++)
            {
                var keys = Enumerable.Range(0, random.Next(1, 4)).Select(_ => new RDFTripleKey(Pick([.. subjects]), Pick([.. Predicates])));
                var withoutTransaction = random.Next(8) == 0;
                var write = new WriteRDFTriplesRequest(
                    Guid.NewGuid().ToString(),
                    withoutTransaction,
                    (random.Next(8) == 0 ? keys : keys.Distinct())
                        .Select(key => withoutTransaction
                            ? WriteRDFTriple.Create(new DeleteRDFTriple(table, key, VersionDetailCondition.None))
                            : RandomWrite(key))
                        .ToImmutableList());
                await CompareAsync($"{(withoutTransaction ? "without transaction " : string.Empty)}{string.Join("; ", write.Items)}", async store =>
                {
                    await store.WriteRDFTriplesAsync(write, CancellationToken.None);
                    return "written";
                });

                // Some keys twice
                var getKeys = subjects.SelectMany(s => Predicates.Select(p => new RDFTripleKey(s, p))).ToImmutableList();
                getKeys = getKeys.AddRange(getKeys.Take(random.Next(3)));
                var consistentRead = random.Next(2) == 0;
                await CompareAsync("get all", async store => string.Join("; ", (await store
                    .GetRDFTriplesAsync(new GetRDFTriplesRequest(table, getKeys, consistentRead), CancellationToken.None)).Items));

                var prefix = Pick("p:", "p:a", "p:a-1", "p:c", "p:z", "q:", "a");
                var limit = random.Next(1, 5);
                var forward = random.Next(2) == 0;

                var subject = Pick([.. subjects]);
                var subjectStart = random.Next(3) == 0 ? new RDFTripleKey(subject, Pick([.. Predicates, "p:aa"])) : null;
                await CompareAsync($"subject query {prefix} {limit} {forward} {subjectStart}", store => PagesAsync(
                    subjectStart,
                    async start =>
                    {
                        var response = await store.QueryRDFTriplesAsync(
                            new QueryRDFTriplesRequest(table, subject, prefix, start, forward, limit, true, false), CancellationToken.None);
                        return (response.Items, response.HasNextPage);
                    },
                    last => last.AsKey(),
                    withOrderOfTies: true));

                var partition = Pick([.. partitions]);
                var partitionStart = random.Next(3) == 0 ? new RDFTripleKeyWithPartition(subject, Pick([.. Predicates, "p:aa"]), partition) : null;
                if (partitionStart != null && subjects.Any(s => s != subject))
                {
                    // DynamoDB does not define where the start falls among entries that have its predicate
                    partitionStart = partitionStart with { Predicate = "p:aa" };
                }

                await CompareAsync($"partition query {prefix} {limit} {forward} {partitionStart}", store => PagesAsync(
                    partitionStart,
                    async start =>
                    {
                        var response = await store.QueryRDFTriplesByPartitionAndPredicateAsync(
                            new QueryRDFTriplesByPartitionAndPredicateRequest(table, partition, prefix, start, forward, limit, true, false), CancellationToken.None);
                        return (response.Items, response.HasNextPage);
                    },
                    last => new RDFTripleKeyWithPartition(last.Subject, last.Predicate, last.Partition),
                    withOrderOfTies: false));

                if (withScans)
                {
                    await CompareAsync($"scan {limit}", store => PagesAsync(
                        null,
                        async start =>
                        {
                            var response = await store.ScanRDFTriplesAsync(new ScanRDFTriplesRequest(table, start, limit, true, false), CancellationToken.None);
                            return (response.Items, response.HasNextPage);
                        },
                        last => last.AsKey(),
                        withOrderOfTies: true));
                }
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

                return random.Next(9) switch
                {
                    < 4 => WriteRDFTriple.Create(new AddRDFTriple(table, item)),
                    4 => WriteRDFTriple.Create(new UpdateRDFTriple(table, item, condition)),
                    5 => WriteRDFTriple.Create(new DeleteRDFTriple(table, key, condition)),
                    6 => WriteRDFTriple.Create(new IncrementRDFTripleAllEdgesVersion(table, key, condition)),
                    7 => WriteRDFTriple.Create(new UpdateRDFTripleAllEdgesVersion(table, key, condition, random.Next(5))),
                    _ => WriteRDFTriple.Create(new CheckRDFTripleVersion(table, key, condition)),
                };
            }

            string Pick(params string[] values)
            {
                return values[random.Next(values.Length)];
            }

            async Task CompareAsync(string request, Func<IRDFTripleStore, Task<string>> call)
            {
                var expected = await OutcomeAsync(() => call(expectedStore));
                var actual = await OutcomeAsync(() => call(actualStore));
                log.Add($"{request} => {expected}".Replace(run, string.Empty, StringComparison.Ordinal));
                Assert.AreEqual(
                    expected.Replace(run, string.Empty, StringComparison.Ordinal),
                    actual.Replace(run, string.Empty, StringComparison.Ordinal),
                    $"\n{string.Join("\n", log.TakeLast(4))}");
            }
        }
#pragma warning restore CA5394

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
            Func<TKey?, Task<(ImmutableList<RDFTriple> Items, bool HasNextPage)>> query,
            Func<RDFTriple, TKey> toKey,
            bool withOrderOfTies)
            where TKey : class
        {
            var pages = new List<ImmutableList<RDFTriple>>();
            for (var hasNextPage = true; hasNextPage;)
            {
                (var page, hasNextPage) = await query(start);
                pages.Add(page);
                Assert.IsTrue(pages.Count < 100, "The pages never end");
                start = hasNextPage ? toKey(page[^1]) : null;
            }

            var order = string.Join(" | ", pages.Select(p => string.Join(",", p.Select(t => t.Predicate))));
            var items = pages.SelectMany(p => p);
            return $"{order} : {string.Join("; ", withOrderOfTies ? items : items.OrderBy(t => t.Predicate, StringComparer.Ordinal).ThenBy(t => t.Subject, StringComparer.Ordinal))}";
        }
    }
}
