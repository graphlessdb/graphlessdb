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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Storage.Services.InMemory
{
    /// <summary>
    /// Behaves as the DynamoDB store does, so that code which works with one works with the other.
    /// RDFTripleStoreDynamoDBLocalTests compares the two.
    /// </summary>
    internal sealed class InMemoryRDFTripleStore(
        IOptions<GraphOptions> graphOptions, IInMemoryRDFEventReader rdfEventHandler) : IRDFTripleStore<StoreType.Data>
    {
        private readonly Threading.Lock _locker = new();
        private readonly IInMemoryRDFEventReader _rdfEventHandler = rdfEventHandler
            ?? throw new ArgumentNullException(nameof(rdfEventHandler));

        // Never modified, only replaced, so that a write that fails part way through changes nothing
        private volatile ImmutableDictionary<string, InMemoryRDFTripleStoreTable> _tables = ImmutableDictionary<string, InMemoryRDFTripleStoreTable>
            .Empty
            .Add(graphOptions.Value.TableName, InMemoryRDFTripleStoreTable.Empty);

        public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var table = GetTable(_tables, request.TableName);
            return Task.FromResult(new GetRDFTriplesResponse(
                request.Keys.Select(key => table.Items.GetValueOrDefault(Validate(key))).ToImmutableList(),
                RDFTripleStoreConsumedCapacity.None()));
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var table = GetTable(_tables, request.TableName);
            var (items, hasNextPage) = GetPage(
                table.KeysBySubject,
                new RDFTripleKey(string.Empty, string.Empty),
                request.ExclusiveStartKey,
                _ => true,
                key => table.Items[key],
                true,
                request.Limit,
                cancellationToken);

            return Task.FromResult(new ScanRDFTriplesResponse(items, hasNextPage, RDFTripleStoreConsumedCapacity.None()));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            var table = GetTable(_tables, request.TableName);
            var (items, hasNextPage) = GetPage(
                table.KeysBySubject,
                Validate(new RDFTripleKey(request.Subject, request.PredicateBeginsWith)),
                request.ExclusiveStartKey,
                key => key.Subject == request.Subject && key.Predicate.StartsWith(request.PredicateBeginsWith, StringComparison.Ordinal),
                key => table.Items[key],
                request.ScanIndexForward,
                request.Limit,
                cancellationToken);

            return Task.FromResult(new QueryRDFTriplesResponse(items, hasNextPage, RDFTripleStoreConsumedCapacity.None()));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            if (request.ExclusiveStartKey != null && request.ExclusiveStartKey.Partition != request.Partition)
            {
                throw new ArgumentException("ExclusiveStartKey partition and request partition are not the same");
            }

            var table = GetTable(_tables, request.TableName);
            var (items, hasNextPage) = GetPage(
                table.KeysByPartition,
                new RDFTripleKeyWithPartition(string.Empty, request.PredicateBeginsWith, request.Partition),
                request.ExclusiveStartKey,
                key => key.Partition == request.Partition && key.Predicate.StartsWith(request.PredicateBeginsWith, StringComparison.Ordinal),
                key => table.Items[new RDFTripleKey(key.Subject, key.Predicate)],
                request.ScanIndexForward,
                request.Limit,
                cancellationToken);

            return Task.FromResult(new QueryRDFTriplesResponse(items, hasNextPage, RDFTripleStoreConsumedCapacity.None()));
        }

        public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            lock (_locker)
            {
                // DynamoDB does not allow this, as every condition is checked before any write is made
                if (request.Items.Select(GetTableNameAndKey).Distinct().Count() < request.Items.Count)
                {
                    throw new GraphlessDBOperationException("A request cannot include more than one operation on an item");
                }

                _tables = request.DisableTransaction
                    ? request.Items.Aggregate(_tables, DeleteIfExists)
                    : request.Items.Aggregate(_tables, Write);
            }

            request.Items.ForEach(OnWriteRDFTripleEvent);
            return Task.FromResult(new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None()));
        }

        public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        private void OnWriteRDFTripleEvent(WriteRDFTriple value)
        {
            if (value.Add != null)
            {
                _rdfEventHandler.OnRDFTripleAdded(value.Add.Item);
                return;
            }

            if (value.Update != null)
            {
                _rdfEventHandler.OnRDFTripleUpdated(value.Update.Item);
                return;
            }
        }

        // The keys that match must be next to each other in the index
        private static (ImmutableList<RDFTriple> Items, bool HasNextPage) GetPage<TKey>(
            ImmutableSortedSet<TKey> index,
            TKey lowerBound,
            TKey? exclusiveStartKey,
            Func<TKey, bool> isMatch,
            Func<TKey, RDFTriple> getItem,
            bool forward,
            int limit,
            CancellationToken cancellationToken)
            where TKey : class
        {
            if (exclusiveStartKey != null && !isMatch(exclusiveStartKey))
            {
                throw new GraphlessDBOperationException("Exclusive start key does not match the request");
            }

            var items = ImmutableList.CreateBuilder<RDFTriple>();
            var position = GetStartPosition(index, lowerBound, exclusiveStartKey, isMatch, forward);
            while (position >= 0 && position < index.Count && isMatch(index[position]))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (items.Count >= limit)
                {
                    return (items.ToImmutable(), true);
                }

                items.Add(getItem(index[position]));
                position += forward ? 1 : -1;
            }

            return (items.ToImmutable(), false);
        }

        private static int GetStartPosition<TKey>(
            ImmutableSortedSet<TKey> index, TKey lowerBound, TKey? exclusiveStartKey, Func<TKey, bool> isMatch, bool forward)
            where TKey : class
        {
            // For a key that is not in the index, this is the complement of the position it would have
            var start = index.IndexOf(exclusiveStartKey ?? lowerBound);
            if (exclusiveStartKey != null)
            {
                return forward
                    ? start >= 0 ? start + 1 : ~start
                    : (start >= 0 ? start : ~start) - 1;
            }

            var first = start >= 0 ? start : ~start;
            if (forward)
            {
                return first;
            }

            // Find the first key after those that match
            var end = index.Count;
            while (first < end)
            {
                var middle = first + ((end - first) / 2);
                if (isMatch(index[middle]))
                {
                    first = middle + 1;
                }
                else
                {
                    end = middle;
                }
            }

            return first - 1;
        }

        private static InMemoryRDFTripleStoreTable GetTable(
            ImmutableDictionary<string, InMemoryRDFTripleStoreTable> tables, string tableName)
        {
            return tables.GetValueOrDefault(tableName)
                ?? throw new GraphlessDBResourceNotFoundException($"Table {tableName} does not exist");
        }

        private static RDFTripleKey Validate(RDFTripleKey key)
        {
            return string.IsNullOrWhiteSpace(key.Subject)
                ? throw new ArgumentException("Subject cannot be null or whitespace.", nameof(key))
                : key;
        }

        private static (string TableName, RDFTripleKey Key) GetTableNameAndKey(WriteRDFTriple value)
        {
            return value switch
            {
                { Add: { } add } => (add.TableName, add.Item.AsKey()),
                { Update: { } update } => (update.TableName, update.Item.AsKey()),
                { Delete: { } delete } => (delete.TableName, delete.Key),
                { UpdateAllEdgesVersion: { } update } => (update.TableName, update.Key),
                { IncrementAllEdgesVersion: { } increment } => (increment.TableName, increment.Key),
                { CheckRDFTripleVersion: { } check } => (check.TableName, check.Key),
                _ => throw new NotSupportedException(),
            };
        }

        private static ImmutableDictionary<string, InMemoryRDFTripleStoreTable> DeleteIfExists(
            ImmutableDictionary<string, InMemoryRDFTripleStoreTable> tables, WriteRDFTriple value)
        {
            if (value.Delete == null)
            {
                throw new NotSupportedException("Only Deletes without a transaction are supported");
            }

            var table = GetTable(tables, value.Delete.TableName);
            return tables.SetItem(value.Delete.TableName, table.Remove(Validate(value.Delete.Key)));
        }

        private static ImmutableDictionary<string, InMemoryRDFTripleStoreTable> Write(
            ImmutableDictionary<string, InMemoryRDFTripleStoreTable> tables, WriteRDFTriple value)
        {
            var (tableName, key) = GetTableNameAndKey(value);
            var table = GetTable(tables, tableName);
            var existing = table.Items.GetValueOrDefault(Validate(key));

            if (value.Add != null)
            {
                return existing == null
                    ? tables.SetItem(tableName, table.Set(value.Add.Item))
                    : throw new GraphlessDBConcurrencyException("Item already exists");
            }

            if (existing == null)
            {
                throw new GraphlessDBConcurrencyException("Item does not exist");
            }

            if (value.Update != null)
            {
                CheckVersion(existing, value.Update.VersionDetailCondition);
                return tables.SetItem(tableName, table.Set(value.Update.Item));
            }

            if (value.Delete != null)
            {
                CheckVersion(existing, value.Delete.VersionDetailCondition);
                return tables.SetItem(tableName, table.Remove(key));
            }

            if (value.UpdateAllEdgesVersion != null)
            {
                CheckVersion(existing, value.UpdateAllEdgesVersion.VersionDetailCondition);
                return tables.SetItem(tableName, table.Set(WithAllEdgesVersion(existing, _ => value.UpdateAllEdgesVersion.AllEdgesVersion)));
            }

            if (value.IncrementAllEdgesVersion != null)
            {
                CheckVersion(existing, value.IncrementAllEdgesVersion.VersionDetailCondition);
                return tables.SetItem(tableName, table.Set(WithAllEdgesVersion(existing, version => version + 1)));
            }

            if (value.CheckRDFTripleVersion != null)
            {
                CheckVersion(existing, value.CheckRDFTripleVersion.VersionDetailCondition);
                return tables;
            }

            throw new NotSupportedException();
        }

        private static void CheckVersion(RDFTriple item, VersionDetailCondition condition)
        {
            if ((condition.NodeVersion.HasValue && condition.NodeVersion != item.VersionDetail?.NodeVersion)
                || (condition.AllEdgesVersion.HasValue && condition.AllEdgesVersion != item.VersionDetail?.AllEdgesVersion))
            {
                throw new GraphlessDBConcurrencyException("Version constraint not matched");
            }
        }

        private static RDFTriple WithAllEdgesVersion(RDFTriple item, Func<int, int> update)
        {
            return item.VersionDetail == null
                ? throw new GraphlessDBOperationException("VersionDetail was not expected to be null")
                : item with { VersionDetail = item.VersionDetail with { AllEdgesVersion = update(item.VersionDetail.AllEdgesVersion) } };
        }
    }
}
