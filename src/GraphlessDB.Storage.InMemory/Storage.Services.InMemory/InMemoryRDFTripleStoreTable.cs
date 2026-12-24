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
using System.Numerics;
using System.Threading;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Verified.LockDecision;
using GraphlessDB.Text;
using GraphlessDB.Verified.StoreDecision;
using StoreDecisions = GraphlessDB.Verified.StoreDecision.__default;

namespace GraphlessDB.Storage.Services.InMemory
{
    /// <summary>
    /// The items in a store, which behave as they do in DynamoDB. A table is never modified, only replaced, so a write
    /// that fails part way through changes nothing. The decisions are src/Verification/StoreDecision.dfy, from which the
    /// C# is generated, and StoreContract.dfy proves what follows from them.
    /// </summary>
    internal sealed class InMemoryRDFTripleStoreTable
    {
        // Sorted by byte value, as DynamoDB sorts strings
        private static readonly Comparer<RDFTripleKey> BySubject = Comparer<RDFTripleKey>.Create((a, b) =>
            Compare((a.Subject, b.Subject), (a.Predicate, b.Predicate)));

        private static readonly Comparer<RDFTripleKeyWithPartition> ByPartition = Comparer<RDFTripleKeyWithPartition>.Create((a, b) =>
            Compare((a.Partition, b.Partition), (a.Predicate, b.Predicate), (a.Subject, b.Subject)));

        private readonly string _name;
        private readonly ImmutableDictionary<RDFTripleKey, RDFTriple> _items;
        private readonly ImmutableSortedSet<RDFTripleKey> _keysBySubject;
        private readonly ImmutableSortedSet<RDFTripleKeyWithPartition> _keysByPartition;

        private InMemoryRDFTripleStoreTable(
            string name,
            ImmutableDictionary<RDFTripleKey, RDFTriple> items,
            ImmutableSortedSet<RDFTripleKey> keysBySubject,
            ImmutableSortedSet<RDFTripleKeyWithPartition> keysByPartition)
        {
            _name = name;
            _items = items;
            _keysBySubject = keysBySubject;
            _keysByPartition = keysByPartition;
        }

        /// <summary>
        /// The items, in order of subject and then predicate.
        /// </summary>
        public IEnumerable<RDFTriple> Items => _keysBySubject.Select(key => _items[key]);

        public static InMemoryRDFTripleStoreTable Create(string name, IReadOnlyCollection<RDFTriple> items)
        {
            return new InMemoryRDFTripleStoreTable(
                name,
                items.ToImmutableDictionary(item => item.AsKey()),
                items.Select(item => item.AsKey()).ToImmutableSortedSet(BySubject),
                items.Select(ToKeyWithPartition).ToImmutableSortedSet(ByPartition));
        }

        public GetRDFTriplesResponse Get(GetRDFTriplesRequest request)
        {
            CheckName(request.TableName);
            return new GetRDFTriplesResponse(
                request.Keys.Select(key => _items.GetValueOrDefault(Validate(key))).ToImmutableList(),
                RDFTripleStoreConsumedCapacity.None());
        }

        public ScanRDFTriplesResponse Scan(ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            CheckName(request.TableName);
            var (items, hasNextPage) = GetPage(
                _keysBySubject,
                new RDFTripleKey(string.Empty, string.Empty),
                request.ExclusiveStartKey,
                _ => true,
                key => key,
                true,
                request.Limit,
                cancellationToken);

            return new ScanRDFTriplesResponse(items, hasNextPage, RDFTripleStoreConsumedCapacity.None());
        }

        public QueryRDFTriplesResponse Query(QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            CheckName(request.TableName);
            var (items, hasNextPage) = GetPage(
                _keysBySubject,
                Validate(new RDFTripleKey(request.Subject, request.PredicateBeginsWith)),
                request.ExclusiveStartKey,
                key => key.Subject == request.Subject && key.Predicate.StartsWith(request.PredicateBeginsWith, StringComparison.Ordinal),
                key => key,
                request.ScanIndexForward,
                request.Limit,
                cancellationToken);

            return new QueryRDFTriplesResponse(items, hasNextPage, RDFTripleStoreConsumedCapacity.None());
        }

        public QueryRDFTriplesResponse Query(QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            if (request.ExclusiveStartKey != null && request.ExclusiveStartKey.Partition != request.Partition)
            {
                throw new ArgumentException("ExclusiveStartKey partition and request partition are not the same");
            }

            CheckName(request.TableName);
            var (items, hasNextPage) = GetPage(
                _keysByPartition,
                new RDFTripleKeyWithPartition(string.Empty, request.PredicateBeginsWith, request.Partition),
                request.ExclusiveStartKey,
                key => key.Partition == request.Partition && key.Predicate.StartsWith(request.PredicateBeginsWith, StringComparison.Ordinal),
                key => new RDFTripleKey(key.Subject, key.Predicate),
                request.ScanIndexForward,
                request.Limit,
                cancellationToken);

            return new QueryRDFTriplesResponse(items, hasNextPage, RDFTripleStoreConsumedCapacity.None());
        }

        /// <summary>
        /// The table after the write. Every item is decided on the table as it was before, as in DynamoDB.
        /// </summary>
        public InMemoryRDFTripleStoreTable Write(WriteRDFTriplesRequest request)
        {
            request = request with { Items = request.Items.Select(ToWellFormed).ToImmutableList() };
            request.CheckItemsAreDistinct();
            var effects = request
                .Items
                .Select(item => (Item: item, Effect: Decide(item, request.DisableTransaction)))
                .ToImmutableList();
            if (effects.Any(e => e.Effect.is_Invalid))
            {
                throw new GraphlessDBOperationException("VersionDetail was not expected to be null");
            }

            var conflict = effects.FirstOrDefault(e => e.Effect.is_Conflict).Item;
            if (conflict != null)
            {
                throw new GraphlessDBConcurrencyException(
                    conflict.Add != null ? "Item already exists" : "Item does not exist, or does not have the version expected");
            }

            return effects.Aggregate(this, (table, e) => table.Apply(e.Item, e.Effect));
        }

        private _IEffect Decide(WriteRDFTriple value, bool disableTransaction)
        {
            var (tableName, key) = value.GetTableNameAndKey();
            CheckName(tableName);
            var existing = _items.GetValueOrDefault(Validate(key));
            var stored = existing == null
                ? Stored.create_Missing()
                : Stored.create_Present(existing.VersionDetail == null
                    ? Option<_IVersion>.create_None()
                    : Option<_IVersion>.create_Some(Verified.StoreDecision.Version.create(
                        existing.VersionDetail.NodeVersion, existing.VersionDetail.AllEdgesVersion)));

            return StoreDecisions.Decide(stored, ToRequest(value, disableTransaction));
        }

        private InMemoryRDFTripleStoreTable Apply(WriteRDFTriple value, _IEffect effect)
        {
            var key = value.GetTableNameAndKey().Key;
            return effect switch
            {
                { is_Keep: true } => this,
                { is_DeleteItem: true } => Remove(key),
                { is_WriteItem: true } => Set(value.Add?.Item ?? value.Update!.Item),
                { is_WriteEdges: true } => Set(_items[key] with
                {
                    VersionDetail = _items[key].VersionDetail! with { AllEdgesVersion = (int)effect.dtor_edges }
                }),
                _ => throw new NotSupportedException(),
            };
        }

        private static _IRequest ToRequest(WriteRDFTriple value, bool disableTransaction)
        {
            return value switch
            {
                { Delete: { } } when disableTransaction => Request.create_RemoveIfPresent(),
                _ when disableTransaction => throw new NotSupportedException("Only Deletes without a transaction are supported"),
                { Add: { } } => Request.create_Add(),
                { Update: { } update } => Request.create_Replace(ToCondition(update.VersionDetailCondition)),
                { Delete: { } delete } => Request.create_Remove(ToCondition(delete.VersionDetailCondition)),
                { UpdateAllEdgesVersion: { } update } => Request.create_SetEdges(ToCondition(update.VersionDetailCondition), update.AllEdgesVersion),
                { IncrementAllEdgesVersion: { } increment } => Request.create_IncrementEdges(ToCondition(increment.VersionDetailCondition)),
                { CheckRDFTripleVersion: { } check } => Request.create_Check(ToCondition(check.VersionDetailCondition)),
                _ => throw new NotSupportedException(),
            };
        }

        private static _ICondition ToCondition(VersionDetailCondition condition)
        {
            return Condition.create(ToOption(condition.NodeVersion), ToOption(condition.AllEdgesVersion));
        }

        private static _IOption<BigInteger> ToOption(int? value)
        {
            return value == null ? Option<BigInteger>.create_None() : Option<BigInteger>.create_Some(value.Value);
        }

        // The keys that match must be next to each other in the index, and none that match can be before the lower bound
        private (ImmutableList<RDFTriple> Items, bool HasNextPage) GetPage<TKey>(
            ImmutableSortedSet<TKey> index,
            TKey lowerBound,
            TKey? exclusiveStartKey,
            Func<TKey, bool> isMatch,
            Func<TKey, RDFTripleKey> toItemKey,
            bool forward,
            int limit,
            CancellationToken cancellationToken)
            where TKey : class
        {
            if (exclusiveStartKey != null && !isMatch(exclusiveStartKey))
            {
                throw new GraphlessDBOperationException("Exclusive start key does not match the request");
            }

            BigInteger Find(Func<TKey, bool> isBefore) => StoreDecisions.Find(index.Count, i => isBefore(index[(int)i]));

            var from = exclusiveStartKey != null && forward
                ? Find(key => index.KeyComparer.Compare(key, exclusiveStartKey) <= 0)
                : Find(key => index.KeyComparer.Compare(key, lowerBound) < 0);
            var to = exclusiveStartKey != null && !forward
                ? Find(key => index.KeyComparer.Compare(key, exclusiveStartKey) < 0)
                : Find(key => index.KeyComparer.Compare(key, lowerBound) < 0 || isMatch(key));

            var page = StoreDecisions.GetPage(from, to, limit, forward);
            var items = ImmutableList.CreateBuilder<RDFTriple>();
            for (var i = 0; i < (int)page.dtor_count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                items.Add(_items[toItemKey(index[(int)page.dtor_first + (forward ? i : -i)])]);
            }

            return (items.ToImmutable(), page.dtor_hasNext);
        }

        private InMemoryRDFTripleStoreTable Set(RDFTriple item)
        {
            var key = item.AsKey();
            var others = Remove(key);
            return new InMemoryRDFTripleStoreTable(
                _name,
                others._items.Add(key, item),
                others._keysBySubject.Add(key),
                others._keysByPartition.Add(ToKeyWithPartition(item)));
        }

        private InMemoryRDFTripleStoreTable Remove(RDFTripleKey key)
        {
            return _items.TryGetValue(key, out var item)
                ? new InMemoryRDFTripleStoreTable(
                    _name,
                    _items.Remove(key),
                    _keysBySubject.Remove(key),
                    _keysByPartition.Remove(ToKeyWithPartition(item)))
                : this;
        }

        private void CheckName(string tableName)
        {
            if (tableName != _name)
            {
                throw new GraphlessDBResourceNotFoundException($"Table {tableName} does not exist");
            }
        }

        private static RDFTripleKey Validate(RDFTripleKey key)
        {
            return string.IsNullOrWhiteSpace(key.Subject)
                ? throw new ArgumentException("Subject cannot be null or whitespace.", nameof(key))
                : ToWellFormed(key);
        }

        // DynamoDB is sent UTF-8, which cannot have half a character
        private static WriteRDFTriple ToWellFormed(WriteRDFTriple value)
        {
            return value switch
            {
                { Add: { } add } => WriteRDFTriple.Create(add with { Item = ToWellFormed(add.Item) }),
                { Update: { } update } => WriteRDFTriple.Create(update with { Item = ToWellFormed(update.Item) }),
                { Delete: { } delete } => WriteRDFTriple.Create(delete with { Key = ToWellFormed(delete.Key) }),
                _ => value,
            };
        }

        private static RDFTripleKey ToWellFormed(RDFTripleKey key)
        {
            return new RDFTripleKey(Utf8Text.ToWellFormed(key.Subject), Utf8Text.ToWellFormed(key.Predicate));
        }

        private static RDFTriple ToWellFormed(RDFTriple item)
        {
            return item with
            {
                Subject = Utf8Text.ToWellFormed(item.Subject),
                Predicate = Utf8Text.ToWellFormed(item.Predicate),
                IndexedObject = Utf8Text.ToWellFormed(item.IndexedObject),
                Object = Utf8Text.ToWellFormed(item.Object),
            };
        }

        private static RDFTripleKeyWithPartition ToKeyWithPartition(RDFTriple item)
        {
            return new RDFTripleKeyWithPartition(item.Subject, item.Predicate, item.Partition);
        }

        private static int Compare(params ReadOnlySpan<(string A, string B)> parts)
        {
            foreach (var (a, b) in parts)
            {
                var result = Utf8Text.Comparer.Compare(a, b);
                if (result != 0)
                {
                    return result;
                }
            }

            return 0;
        }
    }
}
