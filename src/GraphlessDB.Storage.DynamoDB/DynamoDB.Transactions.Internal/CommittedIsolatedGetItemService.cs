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
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Decision = GraphlessDB.Verified.TransactionDecision;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    /// <summary>
    /// Reads the value each item had, at the instant it was read, as of the last transaction to commit. Src/Verification
    /// proves that the decision this makes for each item is right, and Reads.dfy says what it depends on.
    /// </summary>
    public class CommittedIsolatedGetItemService(
        IAmazonDynamoDB client,
        ITransactionStore transactionStore,
        IVersionedItemStore versionedItemStore,
        IItemImageStore itemImageStore,
        IRequestService requestService) : IIsolatedGetItemService<CommittedIsolationLevelServiceType>
    {
        // Reading again is only needed when a transaction finishes during the read, so running out means that something is
        // wrong, such as a lock left behind by a transaction which has been removed.
        private const int MaxAttempts = 10;

        public async Task<GetItemResponse> GetItemAsync(
            GetItemRequest request,
            CancellationToken cancellationToken)
        {
            var projection = new ItemProjection(request.ProjectionExpression, request.ExpressionAttributeNames);
            var itemKey = ItemKey.Create(request.TableName, request.Key.ToImmutableDictionary());
            var committed = new Dictionary<string, Holder>();
            for (var attempt = 1; ; attempt++)
            {
                var response = await client.GetItemAsync(
                    new GetItemRequest
                    {
                        TableName = request.TableName,
                        Key = request.Key,
                        ConsistentRead = attempt > 1 || request.ConsistentRead,
                        ProjectionExpression = projection.RequestExpression,
                        ExpressionAttributeNames = projection.RequestNames,
                    },
                    cancellationToken).ConfigureAwait(false);

                var result = (await ResolveAsync([new ItemRead(itemKey, response.Item ?? [], projection)], committed, cancellationToken).ConfigureAwait(false)).Single();
                if (result.Item != null)
                {
                    return new GetItemResponse
                    {
                        Item = result.Item,
                        IsItemSet = result.Item.Count > 0,
                    };
                }

                ThrowIfLastAttempt(attempt, result);
            }
        }

        public async Task<BatchGetItemResponse> BatchGetItemAsync(BatchGetItemRequest request, CancellationToken cancellationToken)
        {
            var projections = request.RequestItems.ToDictionary(
                k => k.Key,
                v => new ItemProjection(v.Value.ProjectionExpression, v.Value.ExpressionAttributeNames, v.Value.Keys.SelectMany(k => k.Keys).Distinct()));

            var responses = new Dictionary<string, List<Dictionary<string, AttributeValue>>>();
            var unprocessedKeys = new Dictionary<string, KeysAndAttributes>();
            var committed = new Dictionary<string, Holder>();
            var keysToRead = request.RequestItems.ToDictionary(k => k.Key, v => v.Value.Keys);
            for (var attempt = 1; ; attempt++)
            {
                var response = await client.BatchGetItemAsync(
                    new BatchGetItemRequest
                    {
                        RequestItems = keysToRead.ToDictionary(
                            k => k.Key,
                            v => new KeysAndAttributes
                            {
                                ConsistentRead = attempt > 1 || request.RequestItems[v.Key].ConsistentRead,
                                Keys = v.Value,
                                ProjectionExpression = projections[v.Key].RequestExpression,
                                ExpressionAttributeNames = projections[v.Key].RequestNames,
                            }),
                        ReturnConsumedCapacity = request.ReturnConsumedCapacity,
                    },
                    cancellationToken).ConfigureAwait(false);

                foreach (var (tableName, unprocessed) in response.UnprocessedKeys ?? [])
                {
                    // These are for the caller to request again, so must not include what was added to the request
                    var original = request.RequestItems[tableName];
                    unprocessedKeys.TryAdd(tableName, new KeysAndAttributes
                    {
                        ConsistentRead = original.ConsistentRead,
                        Keys = [],
                        ProjectionExpression = original.ProjectionExpression,
                        ExpressionAttributeNames = original.ExpressionAttributeNames,
                    });
                    unprocessedKeys[tableName].Keys.AddRange(unprocessed.Keys);
                }

                // DynamoDB returns the items in any order, and leaves out those that do not exist
                var reads = response
                    .Responses
                    .SelectMany(r => r.Value.Select(item => new ItemRead(GetKey(r.Key, keysToRead[r.Key], item), item, projections[r.Key])))
                    .ToImmutableList();
                var results = await ResolveAsync(reads, committed, cancellationToken).ConfigureAwait(false);

                foreach (var tableName in response.Responses.Keys)
                {
                    responses.TryAdd(tableName, []);
                }

                foreach (var result in results.Where(r => r.Item?.Count > 0))
                {
                    responses[result.Key.TableName].Add(result.Item!);
                }

                var unresolved = results.Where(r => r.Item == null).ToImmutableList();
                if (unresolved.IsEmpty)
                {
                    return new BatchGetItemResponse
                    {
                        Responses = responses,
                        UnprocessedKeys = unprocessedKeys
                    };
                }

                ThrowIfLastAttempt(attempt, unresolved[0]);
                keysToRead = unresolved
                    .GroupBy(r => r.Key.TableName)
                    .ToDictionary(k => k.Key, v => v.Select(r => r.Key.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue())).ToList());
            }
        }

        public async Task<TransactGetItemsResponse> TransactGetItemsAsync(TransactGetItemsRequest request, CancellationToken cancellationToken)
        {
            var gets = request
                .TransactItems
                .Select(i => new
                {
                    Key = ItemKey.Create(i.Get.TableName, i.Get.Key.ToImmutableDictionary()),
                    Projection = new ItemProjection(i.Get.ProjectionExpression, i.Get.ExpressionAttributeNames),
                    i.Get,
                })
                .ToImmutableList();

            var committed = new Dictionary<string, Holder>();
            for (var attempt = 1; ; attempt++)
            {
                var response = await client.TransactGetItemsWhenFreeAsync(
                    new TransactGetItemsRequest
                    {
                        TransactItems = [.. gets
                            .Select(g => new TransactGetItem
                            {
                                Get = new Get
                                {
                                    TableName = g.Get.TableName,
                                    Key = g.Get.Key,
                                    ProjectionExpression = g.Projection.RequestExpression,
                                    ExpressionAttributeNames = g.Projection.RequestNames,
                                }
                            })],
                        ReturnConsumedCapacity = request.ReturnConsumedCapacity,
                    },
                    cancellationToken).ConfigureAwait(false);

                var reads = response
                    .Responses
                    .Select((r, i) => new ItemRead(gets[i].Key, r.Item ?? [], gets[i].Projection))
                    .ToImmutableList();
                var results = await ResolveAsync(reads, committed, cancellationToken).ConfigureAwait(false);

                // The items must all be as of the same instant, so if any has to be read again then they all do
                var unresolved = results.FirstOrDefault(r => r.Item == null);
                if (unresolved == null)
                {
                    return new TransactGetItemsResponse
                    {
                        Responses = [.. results.Select(r => new ItemResponse { Item = r.Item })],
                    };
                }

                ThrowIfLastAttempt(attempt, unresolved);
            }
        }

        private static void ThrowIfLastAttempt(int attempt, ReadResult unresolved)
        {
            if (!Decision.__default.TryAgain(attempt, MaxAttempts))
            {
                throw new TransactionException(
                    unresolved.TransactionId ?? string.Empty, "Ran out of attempts to get a committed image of the item");
            }
        }

        private static ItemKey GetKey(
            string tableName, List<Dictionary<string, AttributeValue>> keys, Dictionary<string, AttributeValue> item)
        {
            return ItemKey.Create(tableName, keys[0].Keys.Where(item.ContainsKey).ToImmutableDictionary(k => k, k => item[k]));
        }

        // Finds the committed value of each item, which is empty if it does not exist, or null if it has to be read again.
        // Transactions found to have committed are added to those given, for use the next time.
        private async Task<ImmutableList<ReadResult>> ResolveAsync(
            ImmutableList<ItemRead> reads, Dictionary<string, Holder> committed, CancellationToken cancellationToken)
        {
            var items = reads
                .Select(read =>
                {
                    var (item, state) = versionedItemStore.GetItemRecordAndTransactionState(read.Item);
                    return new { Read = read, Item = item, State = state };
                })
                .ToImmutableList();

            var lookedUp = (await Task.WhenAll(items
                .Select(i => i.State.TransactionId)
                .OfType<string>()
                .Distinct()
                .Where(id => !committed.ContainsKey(id))
                .Select(async id => new { Id = id, Holder = await TryGetHolderAsync(id, cancellationToken).ConfigureAwait(false) })).ConfigureAwait(false))
                .ToImmutableDictionary(k => k.Id, v => v.Holder);

            var decisions = items
                .Select(i =>
                {
                    var id = i.State.TransactionId;
                    var known = id != null && committed.ContainsKey(id);
                    var holder = id == null ? null : known ? committed[id] : lookedUp[id];
                    var request = holder?.Requests.FirstOrDefault(r => r.Key == i.Read.Key);
                    return new
                    {
                        i.Read,
                        i.Item,
                        TransactionId = id,
                        ImageVersion = id == null || request == null ? null : new TransactionVersion(id, request.RequestId),
                        Decision = Verified.ReadDecision.__default.CommittedRead(
                            id != null,
                            i.State.IsApplied,
                            i.State.IsTransient,
                            ToVerifiedHolder(known, holder),
                            VersionedItemStore.ToVerifiedAction(request?.RequestAction ?? RequestAction.Get)),
                    };
                })
                .ToImmutableList();

            foreach (var (id, holder) in lookedUp)
            {
                if (holder?.HasCommitted == true)
                {
                    committed.Add(id, holder);
                }
            }

            var images = (await Task.WhenAll(decisions
                .Where(d => d.Decision.is_TheImage)
                .Select(d => d.ImageVersion)
                .OfType<TransactionVersion>()
                .Distinct()
                .Select(async version => new { Version = version, Images = await itemImageStore.GetItemImagesAsync(version, cancellationToken).ConfigureAwait(false) })).ConfigureAwait(false))
                .ToImmutableDictionary(k => k.Version, v => v.Images);

            return [.. decisions
                .Select(d => new ReadResult(
                    d.Read.Key,
                    d.TransactionId,
                    d.Decision switch
                    {
                        Verified.ReadDecision.Read_TheItem => d.Read.Projection.RemoveAdded(d.Item),
                        Verified.ReadDecision.Read_Nothing => [],
                        Verified.ReadDecision.Read_TheImage => d.ImageVersion == null
                            ? null
                            : GetImage(images[d.ImageVersion], d.Read),
                        Verified.ReadDecision.Read_ReadAgain => null,
                        _ => throw new UnreachableException(),
                    }))];
        }

        private static Dictionary<string, AttributeValue>? GetImage(ImmutableList<ItemRecord> images, ItemRead read)
        {
            var image = images.FirstOrDefault(v => v.Key == read.Key);
            return image == null
                ? null
                : read.Projection.Apply(image.AttributeValues.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()));
        }

        private static Verified.ReadDecision._IHolder ToVerifiedHolder(bool known, Holder? holder)
        {
            return holder switch
            {
                null => Verified.ReadDecision.Holder.create_Missing(),
                { HasCommitted: false } => Verified.ReadDecision.Holder.create_Uncommitted(),
                _ when known => Verified.ReadDecision.Holder.create_CommittedBeforeRead(),
                _ => Verified.ReadDecision.Holder.create_CommittedSinceRead(),
            };
        }

        private async Task<Holder?> TryGetHolderAsync(string id, CancellationToken cancellationToken)
        {
            try
            {
                var transaction = await transactionStore.GetAsync(new TransactionId(id), true, cancellationToken).ConfigureAwait(false);
                return new Holder(
                    Decision.__default.Commits(transaction.State.ToVerified()),
                    await requestService.GetItemRequestActionsAsync(transaction, cancellationToken).ConfigureAwait(false));
            }
            catch (TransactionNotFoundException)
            {
                return null;
            }
        }

        // An item as DynamoDB returned it
        private sealed record ItemRead(ItemKey Key, Dictionary<string, AttributeValue> Item, ItemProjection Projection);

        private sealed record ReadResult(ItemKey Key, string? TransactionId, Dictionary<string, AttributeValue>? Item);

        // A transaction holding a lock
        private sealed record Holder(bool HasCommitted, ImmutableList<LockedItemRequestAction> Requests);
    }
}
