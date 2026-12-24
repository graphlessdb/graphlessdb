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
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.Linq;
using Microsoft.Extensions.Options;
using Decision = GraphlessDB.Verified.TransactionDecision;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public sealed class VersionedItemStore(
        IOptionsSnapshot<AmazonDynamoDBOptions> options,
        IRequestService requestService,
        ITransactionServiceEvents transactionServiceEvents,
        ITransactionStore transactionStore,
        IAmazonDynamoDB amazonDynamoDB) : IVersionedItemStore
    {
        private const string ConditionalCheckFailed = "ConditionalCheckFailed";
        private const int MaxReleaseAttempts = BusyItems.MaxAttempts;

        public async Task<ImmutableDictionary<ItemKey, ItemTransactionState>> AcquireLocksAsync(
            Transaction transaction,
            AmazonDynamoDBRequest request,
            CancellationToken cancellationToken)
        {
            var onLockItemBeginAsync = transactionServiceEvents.OnAcquireLockAsync;
            if (onLockItemBeginAsync != null)
            {
                await onLockItemBeginAsync(transaction.GetId(), request, cancellationToken);
            }

            var lockItemRequestActions = await requestService.GetItemRequestActionsAsync(transaction, cancellationToken);
            var lockItemRequestActionsByKey = lockItemRequestActions.ToImmutableDictionary(k => k.Key);
            var itemRequestDetails = await requestService.GetItemRequestDetailsAsync(request, cancellationToken);
            var updateDate = DateTime.UtcNow;

            // Each write also checks that the transaction is active, so holds one fewer lock than the maximum
            var batchSize = (int)Decision.__default.LockBatchSize(options.Value.TransactWriteItemCountMaxValue);
            var itemTransactionStatesByKey = ImmutableDictionary<ItemKey, ItemTransactionState>.Empty;
            foreach (var batch in itemRequestDetails.Chunk(batchSize))
            {
                itemTransactionStatesByKey = itemTransactionStatesByKey.AddRange(await AcquireLocksAsync(
                    transaction, [.. batch], lockItemRequestActionsByKey, updateDate, cancellationToken));
            }

            return itemTransactionStatesByKey;
        }

        private async Task<ImmutableDictionary<ItemKey, ItemTransactionState>> AcquireLocksAsync(
            Transaction transaction,
            ImmutableList<ItemRequestDetail> itemRequestDetails,
            ImmutableDictionary<ItemKey, LockedItemRequestAction> lockItemRequestActionsByKey,
            DateTime updateDate,
            CancellationToken cancellationToken)
        {
            var itemTransactionStatesWithExists = itemRequestDetails
                    .Select(itemRequestDetail =>
                    {
                        var exists = GuessExists(itemRequestDetail);
                        return new Tuple<ItemTransactionState, bool>(
                            new ItemTransactionState(
                                itemRequestDetail.Key,
                                exists,
                                transaction.Id,
                                updateDate,
                                !exists,
                                false,
                                lockItemRequestActionsByKey[itemRequestDetail.Key])
                            , exists);
                    })
                    .ToImmutableList();

            try
            {
                var acquireLocksRequest = GetAcquireLocksRequest(transaction, itemTransactionStatesWithExists);
                await amazonDynamoDB.TransactWriteItemsAsync(acquireLocksRequest, cancellationToken);
                return itemTransactionStatesWithExists.ToImmutableDictionary(k => k.Item1.Key, v => v.Item1);
            }
            catch (TransactionCanceledException ex)
            {
                await ThrowIfNotActiveAsync(transaction, itemRequestDetails.Count, ex, cancellationToken);
                var (conflictedItems, failedItemsByKey) = GetConflictedItems(transaction, itemRequestDetails, ex);
                if (!conflictedItems.IsEmpty)
                {
                    throw new TransactionConflictedException(transaction.Id, conflictedItems);
                }

                try
                {
                    var itemTransactionStatesWithExistsAndCorrectedValues = GetCorrectedItemTransactionStates(itemTransactionStatesWithExists, failedItemsByKey);
                    var acquireLocksRequestAttemptTwo = GetAcquireLocksRequest(transaction, itemTransactionStatesWithExistsAndCorrectedValues);
                    await amazonDynamoDB.TransactWriteItemsAsync(acquireLocksRequestAttemptTwo, cancellationToken);
                    return itemTransactionStatesWithExistsAndCorrectedValues.ToImmutableDictionary(k => k.Item1.Key, v => v.Item1);
                }
                catch (TransactionCanceledException ex2)
                {
                    await ThrowIfNotActiveAsync(transaction, itemRequestDetails.Count, ex2, cancellationToken);
                    var (conflictedItems2, _) = GetConflictedItems(transaction, itemRequestDetails, ex2);
                    throw new TransactionConflictedException(
                        transaction.Id, conflictedItems2, "Unable to acquire item lock for item", ex2);
                }
            }
        }

        // The check that the transaction is active follows the item locks in the request
        private async Task ThrowIfNotActiveAsync(
            Transaction transaction,
            int activeCheckIndex,
            TransactionCanceledException ex,
            CancellationToken cancellationToken)
        {
            if (ex.CancellationReasons.ElementAtOrDefault(activeCheckIndex)?.Code != ConditionalCheckFailed)
            {
                return;
            }

            throw await GetRefusalAsync(transaction, "Failed to acquire item locks", ex, cancellationToken);
        }

        // Why a write was refused, when it was not because of the caller's condition
        private async Task<Exception> GetRefusalAsync(Transaction transaction, string otherwise, Exception? ex, CancellationToken cancellationToken)
        {
            var latest = await transactionStore.GetAsync(transaction.GetId(), true, cancellationToken);
            return Decision.__default.MarkOf(latest.State.ToVerified()) switch
            {
                Decision.Mark_Commit => new TransactionCommittedException(transaction.Id, "Transaction is already committed", ex),
                Decision.Mark_Rollback => new TransactionRolledBackException(transaction.Id, "Transaction is already rolled back", ex),
                _ => new TransactionException(transaction.Id, otherwise, ex),
            };
        }

        // The item that a failed condition was checked on, as the caller knows it, if it was asked for. If it was the lock that
        // had gone, which every such condition also checks, then it says so instead.
        private async Task<Dictionary<string, AttributeValue>> GetFailedItemAsync(
            Transaction transaction,
            ItemTransactionState state,
            Dictionary<string, AttributeValue>? item,
            bool returnsItem,
            Exception ex,
            CancellationToken cancellationToken)
        {
            var (found, foundState) = GetItemRecordAndTransactionState(item ?? []);
            return Decision.__default.HasLock(foundState.TransactionId == transaction.Id, foundState.IsApplied, state.IsApplied)
                ? returnsItem ? found : []
                : throw await GetRefusalAsync(transaction, "Failed to apply the request", ex, cancellationToken);
        }

        private static ImmutableList<Tuple<ItemTransactionState, bool>> GetCorrectedItemTransactionStates(ImmutableList<Tuple<ItemTransactionState, bool>> itemTransactionStatesWithExists, ImmutableDictionary<ItemKey, ItemResponseAndTransactionState<ItemRecord>> failedItemsByKey)
        {
            return itemTransactionStatesWithExists
                .Select(itemTransactionStateWithExists =>
                {
                    if (failedItemsByKey.TryGetValue(itemTransactionStateWithExists.Item1.Key, out var failedItem))
                    {
                        var found = Decision.__default.Correct(
                            failedItem.ItemResponse.AttributeValues.IsEmpty,
                            failedItem.TransactionStateValue.IsTransient,
                            failedItem.TransactionStateValue.IsApplied);
                        var itemTransactionState = itemTransactionStateWithExists.Item1 with
                        {
                            IsApplied = found.dtor_applied,
                            IsTransient = found.dtor_transient,
                        };
                        return new Tuple<ItemTransactionState, bool>(itemTransactionState, found.dtor_present);
                    }

                    return itemTransactionStateWithExists;
                })
                .ToImmutableList();
        }

        private Tuple<ImmutableList<TransactionConflictItem>, ImmutableDictionary<ItemKey, ItemResponseAndTransactionState<ItemRecord>>> GetConflictedItems(
            Transaction transaction,
            ImmutableList<ItemRequestDetail> itemRequestDetails,
            TransactionCanceledException ex)
        {
            var failedItems = ex
                .CancellationReasons
                .Take(itemRequestDetails.Count)
                .Select((c, i) =>
                {
                    if (c.Code == ConditionalCheckFailed)
                    {
                        var itemKey = itemRequestDetails[i].Key;
                        return GetItemRecordAndTransactionState(itemKey, c.Item);
                    }

                    return null;
                })
                .WhereNotNull()
                .ToImmutableList();

            var failedItemsByKey = failedItems
                .ToImmutableDictionary(k => k.ItemResponse.Key);

            var conflictedItems = failedItems
                .Where(v => v.TransactionStateValue.TransactionId != null && v.TransactionStateValue.TransactionId != transaction.Id)
                .Select(v => new TransactionConflictItem(
                    v.ItemResponse.Key,
                    v.ItemResponse,
                    v.TransactionStateValue))
                .ToImmutableList();

            return new Tuple<ImmutableList<TransactionConflictItem>, ImmutableDictionary<ItemKey, ItemResponseAndTransactionState<ItemRecord>>>(
                conflictedItems, failedItemsByKey);
        }

        private TransactWriteItemsRequest GetAcquireLocksRequest(Transaction transaction, ImmutableList<Tuple<ItemTransactionState, bool>> itemTransactionStatesWithExists)
        {
            return new TransactWriteItemsRequest
            {
                TransactItems = itemTransactionStatesWithExists
                    .Select(itemTransactionStateWithExists =>
                    {
                        var itemTransactionState = itemTransactionStateWithExists.Item1;
                        var exists = itemTransactionStateWithExists.Item2;
                        return GetAcquireLockRequest(
                            itemTransactionStateWithExists.Item1,
                            itemTransactionStateWithExists.Item2);
                    })
                    .Append(new TransactWriteItem { ConditionCheck = transactionStore.GetActiveCheck(transaction.GetId()) })
                    .ToList()
            };
        }

        public async Task<AmazonWebServiceResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            CancellationToken cancellationToken)
        {
            var onApplyRequestAsync = transactionServiceEvents.OnApplyRequestAsync;
            if (onApplyRequestAsync != null)
            {
                await onApplyRequestAsync(request.Transaction.GetId(), request.Request, cancellationToken);
            }

            return request.Request switch
            {
                PutItemRequest putItemRequest => await ApplyRequestAsync(request, putItemRequest, cancellationToken),
                UpdateItemRequest updateItemRequest => await ApplyRequestAsync(request, updateItemRequest, cancellationToken),
                DeleteItemRequest deleteItemRequest => await ApplyRequestAsync(request, deleteItemRequest, cancellationToken),
                GetItemRequest getItemRequest => await ApplyRequestAsync(request, getItemRequest, cancellationToken),
                TransactGetItemsRequest transactGetItemsRequest => await ApplyRequestAsync(request, transactGetItemsRequest, cancellationToken),
                TransactWriteItemsRequest transactWriteItemsRequest => await ApplyRequestAsync(request, transactWriteItemsRequest, cancellationToken),
                _ => throw new NotSupportedException("Request type not supported"),
            };
        }

        public async Task ReleaseLocksAsync(
            Transaction transaction,
            bool rollback,
            ImmutableDictionary<ItemKey, ItemRecord> rollbackImagesByKey,
            CancellationToken cancellationToken)
        {
            var onReleaseLockAsync = transactionServiceEvents.OnReleaseLocksAsync;
            if (onReleaseLockAsync != null)
            {
                await onReleaseLockAsync(transaction.GetId(), rollback, cancellationToken);
            }

            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    await TryReleaseLocksAsync(transaction, rollback, rollbackImagesByKey, cancellationToken);
                    return;
                }
                catch (TransactionCanceledException ex) when (
                    Decision.__default.TryAgain(attempt, MaxReleaseAttempts) && ex.CancellationReasons.Any(r => r.Code == ConditionalCheckFailed))
                {
                    // Another process driving this transaction changed an item after we read it, so read it again
                }
                catch (TransactionCanceledException ex) when (Decision.__default.TryAgain(attempt, MaxReleaseAttempts) && BusyItems.IsCause(ex))
                {
                    await BusyItems.DelayAsync(attempt, cancellationToken);
                }
            }
        }

        private async Task TryReleaseLocksAsync(
            Transaction transaction,
            bool rollback,
            ImmutableDictionary<ItemKey, ItemRecord> rollbackImagesByKey,
            CancellationToken cancellationToken)
        {
            var itemTransactionStates = await GetItemTransactionStatesAsync(transaction, cancellationToken);

            var releaseLocksRequest = new TransactWriteItemsRequest
            {
                TransactItems = itemTransactionStates
                    .Select(itemTransactionState =>
                    {
                        var itemKey = itemTransactionState.Key;
                        rollbackImagesByKey.TryGetValue(itemKey, out var rollbackImage);
                        return ToReleaseLockTransactWriteItem(
                            transaction.GetId(),
                            itemKey,
                            itemTransactionState,
                            rollback,
                            rollbackImage);
                    })
                    .WhereNotNull()
                    .ToList()
            };

            if (releaseLocksRequest.TransactItems.Count == 0)
            {
                return;
            }

            await BatchedTransactWriteItemsAsync(releaseLocksRequest, cancellationToken);
        }

        private async Task<TransactGetItemsResponse> BatchedTransactGetItemsAsync(
            TransactGetItemsRequest request,
            CancellationToken cancellationToken)
        {
            var responses = await Task.WhenAll(
                ToBatchedRequests(request, options.Value.TransactGetItemCountMaxValue)
                .Select(r => amazonDynamoDB.TransactGetItemsWhenFreeAsync(r, cancellationToken)));

            return new TransactGetItemsResponse
            {
                Responses = responses
                    .SelectMany(r => r.Responses)
                    .ToList()
            };
        }

        private async Task<TransactWriteItemsResponse> BatchedTransactWriteItemsAsync(
            TransactWriteItemsRequest request,
            CancellationToken cancellationToken)
        {
            var responses = await Task.WhenAll(
                ToBatchedRequests(request, options.Value.TransactWriteItemCountMaxValue)
                .Select(async r =>
                {
                    return await amazonDynamoDB.TransactWriteItemsAsync(r, cancellationToken);
                }));

            return new TransactWriteItemsResponse
            {
            };
        }

        private static ImmutableList<TransactGetItemsRequest> ToBatchedRequests(
            TransactGetItemsRequest source, int batchSize)
        {
            return source
                .TransactItems
                .ToListBatches(batchSize)
                .Select(batch => new TransactGetItemsRequest { TransactItems = batch })
                .ToImmutableList();
        }

        private static ImmutableList<TransactWriteItemsRequest> ToBatchedRequests(
            TransactWriteItemsRequest source, int batchSize)
        {
            return source
                .TransactItems
                .ToListBatches(batchSize)
                .Select(batch => new TransactWriteItemsRequest { TransactItems = batch })
                .ToImmutableList();
        }

        public async Task ReleaseLocksAsync(
            TransactionId id,
            TransactionId owningTransactionId,
            ImmutableList<ItemKey> itemKeys,
            bool rollback,
            ImmutableDictionary<ItemKey, ItemTransactionState> itemTransactionStatesByKey,
            ImmutableDictionary<ItemKey, ItemRecord> rollbackImagesByKey,
            CancellationToken cancellationToken)
        {
            if (!rollback)
            {
                throw new ArgumentException("Only rollback is supported with this method", nameof(rollback));
            }

            var onReleaseLockFromOtherTransactionAsync = transactionServiceEvents.OnReleaseLockFromOtherTransactionAsync;
            if (onReleaseLockFromOtherTransactionAsync != null)
            {
                await onReleaseLockFromOtherTransactionAsync(id, owningTransactionId, cancellationToken);
            }

            var releaseLocksRequest = new TransactWriteItemsRequest
            {
                TransactItems = itemKeys
                    .Select(itemKey =>
                    {
                        rollbackImagesByKey.TryGetValue(itemKey, out var rollbackImage);
                        var itemTransactionState = itemTransactionStatesByKey[itemKey];
                        return ToReleaseLockTransactWriteItem(
                            owningTransactionId,
                            itemKey,
                            itemTransactionState,
                            true,
                            rollbackImage);
                    })
                    .WhereNotNull()
                    .ToList()
            };

            if (releaseLocksRequest.TransactItems.Count == 0)
            {
                return;
            }

            await amazonDynamoDB.TransactWriteItemsAsync(releaseLocksRequest, cancellationToken);
        }

        public async Task<ImmutableList<ItemRecord>> GetItemsToBackupAsync(
            TransactionId id,
            AmazonDynamoDBRequest request,
            CancellationToken cancellationToken)
        {
            var itemRequestDetails = await requestService.GetItemRequestDetailsAsync(request, cancellationToken);

            var indexesToFetch = Enumerable
                .Range(0, itemRequestDetails.Count)
                .Where(i => Decision.__default.Writes(ToVerifiedAction(itemRequestDetails[i].RequestAction)))
                .ToImmutableList();
            var itemKeysToFetch = indexesToFetch.Select(i => itemRequestDetails[i].Key).ToImmutableList();

            if (itemKeysToFetch.IsEmpty)
            {
                return [];
            }

            var getItemsRequest = new TransactGetItemsRequest
            {
                TransactItems = itemKeysToFetch
                    .Select(itemKey => new TransactGetItem
                    {
                        Get = new Get
                        {
                            TableName = itemKey.TableName,
                            Key = itemKey.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue())
                        }
                    })
                    .ToList()
            };

            TransactGetItemsResponse getItemsResponse;
            try
            {
                getItemsResponse = await amazonDynamoDB.TransactGetItemsWhenFreeAsync(getItemsRequest, cancellationToken);
            }
            catch (TransactionCanceledException ex)
            {
                ex.CancellationReasons = ex.CancellationReasons.InRequestOrder(indexesToFetch, itemRequestDetails.Count);
                throw;
            }

            var itemsAndTransactionStates = getItemsResponse
                .Responses
                .Select((r, i) =>
                {
                    var itemRecordAndTransState = GetItemRecordAndTransactionState(r.Item);
                    return new
                    {
                        ItemKey = itemKeysToFetch[i],
                        Item = itemRecordAndTransState.Item1,
                        TransactionState = itemRecordAndTransState.Item2,
                    };
                })
                .ToImmutableList();

            // If the lock has gone then so has the need for a backup, and the item may hold another transaction's value
            return itemsAndTransactionStates
                .Where(v => Decision.__default.NeedsBackup(
                    v.TransactionState.TransactionId == id.Id, v.TransactionState.IsTransient, v.TransactionState.IsApplied))
                .Select(v => new ItemRecord(v.ItemKey, v.Item.ToImmutableDictionary(k => k.Key, v => ImmutableAttributeValue.Create(v.Value))))
                .ToImmutableList();
        }

        private static bool GuessExists(ItemRequestDetail value)
        {
            return Decision.__default.GuessExists(
                ToVerifiedAction(value.RequestAction),
                value.ConditionExpression?.Contains("attribute_exists") ?? false);
        }

        public ItemResponseAndTransactionState<ItemRecord> GetItemRecordAndTransactionState(
            ItemKey itemKey,
            Dictionary<string, AttributeValue> item)
        {
            var transactionState = GetItemTransactionState(item);

            var itemRecord = Decision.__default.IsPlaceholder(transactionState.IsTransient, transactionState.IsApplied)
                ? new ItemRecord(itemKey, ImmutableDictionary<string, ImmutableAttributeValue>.Empty)
                : new ItemRecord(itemKey, item
                    .Where(kv => !ItemAttributeName.Values.Contains(new ItemAttributeName(kv.Key)))
                    .ToImmutableDictionary(k => k.Key, v => ImmutableAttributeValue.Create(v.Value)));

            return new ItemResponseAndTransactionState<ItemRecord>(
                itemRecord,
                transactionState);
        }

        public Tuple<Dictionary<string, AttributeValue>, TransactionStateValue> GetItemRecordAndTransactionState(
            Dictionary<string, AttributeValue> item)
        {
            var transactionState = GetItemTransactionState(item);

            var itemRecord = Decision.__default.IsPlaceholder(transactionState.IsTransient, transactionState.IsApplied)
                ? []
                : item
                    .Where(kv => !ItemAttributeName.Values.Contains(new ItemAttributeName(kv.Key)))
                    .ToDictionary(k => k.Key, v => v.Value);

            return new Tuple<Dictionary<string, AttributeValue>, TransactionStateValue>(
                itemRecord,
                transactionState);
        }

        private static TransactionStateValue GetItemTransactionState(Dictionary<string, AttributeValue> item)
        {
            item.TryGetValue(ItemAttributeName.TXID.Value, out var transactionId);
            item.TryGetValue(ItemAttributeName.DATE.Value, out var lastUpdatedDate);
            item.TryGetValue(ItemAttributeName.TRANSIENT.Value, out var isTransient);
            item.TryGetValue(ItemAttributeName.APPLIED.Value, out var isApplied);
            return new TransactionStateValue(
                item.Count > 0,
                transactionId?.S,
                lastUpdatedDate != null ? new DateTime(long.Parse(lastUpdatedDate.N, CultureInfo.InvariantCulture)) : null,
                isTransient != null,
                isApplied != null);
        }

        private async Task<ImmutableList<ItemTransactionState>> GetItemTransactionStatesAsync(
            Transaction transaction,
            CancellationToken cancellationToken)
        {
            var itemRequestActions = await requestService.GetItemRequestActionsAsync(transaction, cancellationToken);

            var transactGetItemsRequest = new TransactGetItemsRequest
            {
                TransactItems = itemRequestActions
                    .Select(itemRequestAction => new TransactGetItem
                    {
                        Get = new Get
                        {
                            TableName = itemRequestAction.Key.TableName,
                            Key = itemRequestAction.Key.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                            // Fetch the Key attributes and the transaction attributes.  The key attributes are required to tell if a 'delete' operation has been fully committed
                            ProjectionExpression = string.Join(", ", GetKeyPlaceholders(itemRequestAction.Key).Concat(ItemAttributeName.Values.Select(v => $"#{v.Value}"))),
                            ExpressionAttributeNames = WithKeyNames(itemRequestAction.Key, ItemAttributeName.Values.ToDictionary(k => $"#{k.Value}", v => v.Value))
                        }
                    })
                    .ToList()
            };

            if (transactGetItemsRequest.TransactItems.Count == 0)
            {
                return [];
            }

            var transactGetItemsResponse = await BatchedTransactGetItemsAsync(
                transactGetItemsRequest, cancellationToken);

            return transactGetItemsResponse
                .Responses
                .Select((response, i) =>
                {
                    var itemRequestAction = itemRequestActions[i];
                    return ItemTransactionState.Create(itemRequestAction.Key, GetItemTransactionState(response.Item), itemRequestAction);
                })
                .ToImmutableList();
        }

        private async Task<UpdateItemResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            UpdateItemRequest updateItemRequest,
            CancellationToken cancellationToken)
        {
            var itemKeys = await requestService.GetItemKeysAsync(updateItemRequest, cancellationToken);
            var itemKey = itemKeys.Single();
            var itemTransactionState = request.ItemTransactionStatesByKey[itemKey];
            Dictionary<string, AttributeValue>? updated = null;
            if (GetApplication(itemTransactionState, RequestAction.Update, updateItemRequest.ConditionExpression).is_Send)
            {
                var expression = LockedExpression.Create(
                    itemTransactionState,
                    request.Transaction.GetId(),
                    updateItemRequest.ConditionExpression,
                    updateItemRequest.ExpressionAttributeNames,
                    updateItemRequest.ExpressionAttributeValues,
                    updateItemRequest.UpdateExpression);

                try
                {
                    var response = await amazonDynamoDB.UpdateItemAsync(new UpdateItemRequest
                    {
                        TableName = updateItemRequest.TableName,
                        Key = Copy(updateItemRequest.Key),
                        UpdateExpression = expression.AddApplied(updateItemRequest.UpdateExpression),
                        ConditionExpression = expression.Condition,
                        ExpressionAttributeNames = expression.Names,
                        ExpressionAttributeValues = expression.Values,
                        ReturnValues = updateItemRequest.ReturnValues,
                        ReturnConsumedCapacity = updateItemRequest.ReturnConsumedCapacity,
                        ReturnItemCollectionMetrics = updateItemRequest.ReturnItemCollectionMetrics,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }, cancellationToken);
                    updated = response.Attributes;
                }
                catch (ConditionalCheckFailedException ex)
                {
                    ex.Item = await GetFailedItemAsync(
                        request.Transaction,
                        itemTransactionState,
                        ex.Item,
                        updateItemRequest.ReturnValuesOnConditionCheckFailure == ReturnValuesOnConditionCheckFailure.ALL_OLD,
                        ex,
                        cancellationToken);
                    throw;
                }
            }

            if (updateItemRequest.ReturnValues == ReturnValue.ALL_OLD)
            {
                return new UpdateItemResponse { Attributes = GetOldAttributes(request, itemKey) };
            }

            if (updateItemRequest.ReturnValues == ReturnValue.ALL_NEW)
            {
                return new UpdateItemResponse
                {
                    Attributes = updated == null
                        ? await GetLockedItemAsync(request.Transaction, itemKey, cancellationToken)
                        : GetItemRecordAndTransactionState(updated).Item1
                };
            }

            return new UpdateItemResponse { Attributes = [] };
        }

        // The item as it was before the transaction, which is backed up unless it did not exist
        private static Dictionary<string, AttributeValue> GetOldAttributes(ApplyRequestRequest request, ItemKey itemKey)
        {
            return request.ItemTransactionStatesByKey[itemKey].IsTransient
                ? []
                : request.ItemsToBackupByKey[itemKey].AttributeValues.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue());
        }

        private async Task<Dictionary<string, AttributeValue>> GetLockedItemAsync(
            Transaction transaction, ItemKey itemKey, CancellationToken cancellationToken)
        {
            var response = await amazonDynamoDB.GetItemAsync(new GetItemRequest
            {
                TableName = itemKey.TableName,
                Key = itemKey.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                ConsistentRead = true,
            }, cancellationToken);
            return await GetReadItemAsync(transaction, response.Item, cancellationToken);
        }

        private async Task<TransactGetItemsResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            TransactGetItemsRequest transactGetItemsRequest,
            CancellationToken cancellationToken)
        {
            var missing = transactGetItemsRequest
                .TransactItems
                .Select(i => IsMissing(request, ItemKey.Create(i.Get.TableName, i.Get.Key.ToImmutableDictionary())))
                .ToImmutableList();

            var items = new Queue<Dictionary<string, AttributeValue>>();
            if (missing.Contains(false))
            {
                try
                {
                    var response = await amazonDynamoDB.TransactGetItemsWhenFreeAsync(new TransactGetItemsRequest
                    {
                        TransactItems = transactGetItemsRequest.TransactItems.Where((_, i) => !missing[i]).Select(WithTransactionAttributes).ToList()
                    }, cancellationToken);
                    foreach (var itemResponse in response.Responses)
                    {
                        items.Enqueue(await GetReadItemAsync(request.Transaction, itemResponse.Item, cancellationToken));
                    }
                }
                catch (TransactionCanceledException ex)
                {
                    ex.CancellationReasons = ex.CancellationReasons.InRequestOrder(
                        [.. Enumerable.Range(0, missing.Count).Where(i => !missing[i])], missing.Count);
                    throw;
                }
            }

            return new TransactGetItemsResponse
            {
                Responses = missing
                    .Select(isMissing => new ItemResponse { Item = isMissing ? [] : items.Dequeue() })
                    .ToList()
            };
        }

        private static TransactGetItem WithTransactionAttributes(TransactGetItem item)
        {
            var projection = new ItemProjection(item.Get.ProjectionExpression, item.Get.ExpressionAttributeNames);
            return new TransactGetItem
            {
                Get = new Get
                {
                    TableName = item.Get.TableName,
                    Key = item.Get.Key,
                    ProjectionExpression = projection.RequestExpression,
                    ExpressionAttributeNames = projection.RequestNames,
                }
            };
        }

        // Without the lock it could be the value of another transaction, which may never commit
        private async Task<Dictionary<string, AttributeValue>> GetReadItemAsync(
            Transaction transaction, Dictionary<string, AttributeValue>? item, CancellationToken cancellationToken)
        {
            var (found, state) = GetItemRecordAndTransactionState(item ?? []);
            return Decision.__default.HasLock(state.TransactionId == transaction.Id, state.IsApplied, state.IsApplied)
                ? found
                : throw await GetRefusalAsync(transaction, "Failed to read the item", null, cancellationToken);
        }

        // Whether the item does not exist as far as this transaction is concerned, although it has a row
        private static bool IsMissing(ApplyRequestRequest request, ItemKey itemKey)
        {
            var state = request.ItemTransactionStatesByKey[itemKey];
            return Decision.__default.IsMissing(
                ToVerifiedAction(state.LockItemRequestAction.RequestAction), state.IsTransient, state.IsApplied);
        }

        private async Task<TransactWriteItemsResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            TransactWriteItemsRequest transactWriteItemsRequest,
            CancellationToken cancellationToken)
        {
            var itemRequestDetails = await requestService.GetItemRequestDetailsAsync(transactWriteItemsRequest, cancellationToken);

            var unlockedItemsExist = request.ItemTransactionStatesByKey
                .Values
                .Where(v => v.TransactionId != request.Transaction.Id)
                .Any();

            if (unlockedItemsExist)
            {
                await transactionStore.GetAsync(request.Transaction.GetId(), true, cancellationToken);
                throw new InvalidOperationException("All items should be locked");
            }

            var states = itemRequestDetails.Select(d => request.ItemTransactionStatesByKey[d.Key]).ToImmutableList();
            var writes = transactWriteItemsRequest
                .TransactItems
                .Select((item, i) => (Index: i, Write: ToApplyTransactWriteItem(request.Transaction.GetId(), states[i], item)))
                .Where(w => w.Write != null)
                .ToImmutableList();

            if (writes.IsEmpty)
            {
                // There may not be any requests to actually process if they were deletes
                return new TransactWriteItemsResponse();
            }

            try
            {
                return await amazonDynamoDB.TransactWriteItemsAsync(
                    new TransactWriteItemsRequest { TransactItems = [.. writes.Select(w => w.Write)] }, cancellationToken);
            }
            catch (TransactionCanceledException ex)
            {
                foreach (var (index, reason) in writes.Select(w => w.Index).Zip(ex.CancellationReasons ?? []).Where(r => r.Second.Code == ConditionalCheckFailed))
                {
                    reason.Item = await GetFailedItemAsync(
                        request.Transaction,
                        states[index],
                        reason.Item,
                        transactWriteItemsRequest.TransactItems[index].ReturnsFailedItem(),
                        ex,
                        cancellationToken);
                }

                ex.CancellationReasons = ex.CancellationReasons.InRequestOrder([.. writes.Select(w => w.Index)], states.Count);
                throw;
            }
        }

        private static TransactWriteItem? ToApplyTransactWriteItem(TransactionId id, ItemTransactionState state, TransactWriteItem item)
        {
            if (GetApplication(state, RequestService.GetRequestAction(item), RequestService.GetConditionExpression(item)).is_CheckApplied)
            {
                var applied = LockedExpression.AlreadyApplied(id);
                return new TransactWriteItem
                {
                    ConditionCheck = new ConditionCheck
                    {
                        TableName = state.Key.TableName,
                        Key = state.Key.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                        ConditionExpression = applied.Condition,
                        ExpressionAttributeNames = applied.Names,
                        ExpressionAttributeValues = applied.Values,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            if (item.Delete != null)
            {
                return ToApplyDelete(
                    id,
                    state,
                    item.Delete.ConditionExpression,
                    item.Delete.ExpressionAttributeNames,
                    item.Delete.ExpressionAttributeValues);
            }

            if (item.ConditionCheck != null)
            {
                var expression = LockedExpression.Create(
                    state,
                    id,
                    item.ConditionCheck.ConditionExpression,
                    item.ConditionCheck.ExpressionAttributeNames,
                    item.ConditionCheck.ExpressionAttributeValues);
                return ToConditionCheck(state.Key, expression);
            }

            if (item.Put != null)
            {
                var expression = LockedExpression.Create(
                    state,
                    id,
                    item.Put.ConditionExpression,
                    item.Put.ExpressionAttributeNames,
                    item.Put.ExpressionAttributeValues);
                return new TransactWriteItem
                {
                    Put = new Put
                    {
                        TableName = item.Put.TableName,
                        Item = GetAppliedItem(id, state, item.Put.Item),
                        ConditionExpression = expression.Condition,
                        ExpressionAttributeNames = expression.Names,
                        ExpressionAttributeValues = expression.Values,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            if (item.Update != null)
            {
                var expression = LockedExpression.Create(
                    state,
                    id,
                    item.Update.ConditionExpression,
                    item.Update.ExpressionAttributeNames,
                    item.Update.ExpressionAttributeValues,
                    item.Update.UpdateExpression);
                return new TransactWriteItem
                {
                    Update = new Update
                    {
                        TableName = item.Update.TableName,
                        Key = Copy(item.Update.Key),
                        UpdateExpression = expression.AddApplied(item.Update.UpdateExpression),
                        ConditionExpression = expression.Condition,
                        ExpressionAttributeNames = expression.Names,
                        ExpressionAttributeValues = expression.Values,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            throw new NotSupportedException();
        }

        private static Decision._IApplication GetApplication(ItemTransactionState state, RequestAction action, string? conditionExpression)
        {
            return Decision.__default.Apply(ToVerifiedAction(action), state.IsApplied, !string.IsNullOrWhiteSpace(conditionExpression));
        }

        // Items are deleted when the lock is released, so until then there is only the condition to check
        private static TransactWriteItem? ToApplyDelete(
            TransactionId id,
            ItemTransactionState state,
            string? conditionExpression,
            Dictionary<string, string>? names,
            Dictionary<string, AttributeValue>? values)
        {
            return GetApplication(state, RequestAction.Delete, conditionExpression).is_Omit
                ? null
                : ToConditionCheck(
                    state.Key,
                    LockedExpression.Create(state, id, conditionExpression, names, values));
        }

        private static TransactWriteItem ToConditionCheck(
            ItemKey itemKey,
            LockedExpression expression)
        {
            return new TransactWriteItem
            {
                ConditionCheck = new ConditionCheck
                {
                    TableName = itemKey.TableName,
                    Key = itemKey.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                    ConditionExpression = expression.Condition,
                    ExpressionAttributeNames = expression.Names,
                    ExpressionAttributeValues = expression.Values,
                    ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                }
            };
        }

        // A put replaces the whole item, so has to include the lock
        private static Dictionary<string, AttributeValue> GetAppliedItem(
            TransactionId id, ItemTransactionState state, Dictionary<string, AttributeValue> item)
        {
            var date = state.LastUpdatedDate ?? DateTime.UtcNow;
            var appliedItem = Copy(item);
            appliedItem.Add(ItemAttributeName.TXID.Value, AttributeValueFactory.CreateS(id.Id));
            appliedItem.Add(ItemAttributeName.APPLIED.Value, AttributeValueFactory.CreateS(TransactionConstants.BooleanTrueAttrVal));
            appliedItem.Add(ItemAttributeName.DATE.Value, AttributeValueFactory.CreateN(date.Ticks.ToString(CultureInfo.InvariantCulture)));
            if (state.IsTransient)
            {
                appliedItem.Add(ItemAttributeName.TRANSIENT.Value, AttributeValueFactory.CreateS(TransactionConstants.BooleanTrueAttrVal));
            }

            return appliedItem;
        }

        private static Dictionary<string, AttributeValue> Copy(Dictionary<string, AttributeValue> attributes)
        {
            return attributes.ToDictionary(k => k.Key, v => LockedExpression.Copy(v.Value));
        }

        private async Task<PutItemResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            PutItemRequest putItemRequest,
            CancellationToken cancellationToken)
        {
            var itemKeys = await requestService.GetItemKeysAsync(putItemRequest, cancellationToken);
            var itemKey = itemKeys.Single();
            var itemTransactionState = request.ItemTransactionStatesByKey[itemKey];
            if (GetApplication(itemTransactionState, RequestAction.Put, putItemRequest.ConditionExpression).is_Send)
            {
                var expression = LockedExpression.Create(
                    itemTransactionState,
                    request.Transaction.GetId(),
                    putItemRequest.ConditionExpression,
                    putItemRequest.ExpressionAttributeNames,
                    putItemRequest.ExpressionAttributeValues);

                try
                {
                    await amazonDynamoDB.PutItemAsync(new PutItemRequest
                    {
                        TableName = putItemRequest.TableName,
                        Item = GetAppliedItem(request.Transaction.GetId(), itemTransactionState, putItemRequest.Item),
                        ConditionExpression = expression.Condition,
                        ExpressionAttributeNames = expression.Names,
                        ExpressionAttributeValues = expression.Values,
                        ReturnConsumedCapacity = putItemRequest.ReturnConsumedCapacity,
                        ReturnItemCollectionMetrics = putItemRequest.ReturnItemCollectionMetrics,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }, cancellationToken);
                }
                catch (ConditionalCheckFailedException ex)
                {
                    ex.Item = await GetFailedItemAsync(
                        request.Transaction,
                        itemTransactionState,
                        ex.Item,
                        putItemRequest.ReturnValuesOnConditionCheckFailure == ReturnValuesOnConditionCheckFailure.ALL_OLD,
                        ex,
                        cancellationToken);
                    throw;
                }
            }

            return new PutItemResponse
            {
                Attributes = putItemRequest.ReturnValues == ReturnValue.ALL_OLD ? GetOldAttributes(request, itemKey) : []
            };
        }

        private async Task<DeleteItemResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            DeleteItemRequest deleteItemRequest,
            CancellationToken cancellationToken)
        {
            var itemKey = ItemKey.Create(deleteItemRequest.TableName, deleteItemRequest.Key.ToImmutableDictionary());
            var check = ToApplyDelete(
                request.Transaction.GetId(),
                request.ItemTransactionStatesByKey[itemKey],
                deleteItemRequest.ConditionExpression,
                deleteItemRequest.ExpressionAttributeNames,
                deleteItemRequest.ExpressionAttributeValues);

            if (check != null)
            {
                try
                {
                    await amazonDynamoDB.TransactWriteItemsAsync(new TransactWriteItemsRequest { TransactItems = [check] }, cancellationToken);
                }
                catch (TransactionCanceledException ex) when (ex.CancellationReasons?.FirstOrDefault()?.Code == ConditionalCheckFailed)
                {
                    // As if the item had been deleted now
                    throw new ConditionalCheckFailedException("The conditional request failed", ex)
                    {
                        Item = await GetFailedItemAsync(
                            request.Transaction,
                            request.ItemTransactionStatesByKey[itemKey],
                            ex.CancellationReasons[0].Item,
                            deleteItemRequest.ReturnValuesOnConditionCheckFailure == ReturnValuesOnConditionCheckFailure.ALL_OLD,
                            ex,
                            cancellationToken)
                    };
                }
            }

            return new DeleteItemResponse
            {
                Attributes = deleteItemRequest.ReturnValues == ReturnValue.ALL_OLD ? GetOldAttributes(request, itemKey) : []
            };
        }

        private async Task<GetItemResponse> ApplyRequestAsync(
            ApplyRequestRequest request,
            GetItemRequest getItemRequest,
            CancellationToken cancellationToken)
        {
            var itemKey = ItemKey.Create(getItemRequest.TableName, getItemRequest.Key.ToImmutableDictionary());
            if (IsMissing(request, itemKey))
            {
                return new GetItemResponse { Item = [] };
            }

            var projection = new ItemProjection(getItemRequest.ProjectionExpression, getItemRequest.ExpressionAttributeNames);
            var response = await amazonDynamoDB.GetItemAsync(new GetItemRequest
            {
                TableName = getItemRequest.TableName,
                Key = getItemRequest.Key,
                ProjectionExpression = projection.RequestExpression,
                ExpressionAttributeNames = projection.RequestNames,
                ReturnConsumedCapacity = getItemRequest.ReturnConsumedCapacity,

                // Otherwise it could return the item as it was before it was locked
                ConsistentRead = true,
            }, cancellationToken);
            return new GetItemResponse { Item = await GetReadItemAsync(request.Transaction, response.Item, cancellationToken) };
        }

        // Key attributes may have names that cannot be used in expressions, such as reserved words
        private static IEnumerable<string> GetKeyPlaceholders(ItemKey itemKey)
        {
            return itemKey.Key.Items.Select((_, i) => $"#_Key{i}");
        }

        private static Dictionary<string, string> WithKeyNames(ItemKey itemKey, Dictionary<string, string> names)
        {
            foreach (var (placeholder, attribute) in GetKeyPlaceholders(itemKey).Zip(itemKey.Key.Items))
            {
                names.Add(placeholder, attribute.Key);
            }

            return names;
        }

        private static TransactWriteItem GetAcquireLockRequest(
            ItemTransactionState itemTransactionState,
            bool exists)
        {
            if (string.IsNullOrWhiteSpace(itemTransactionState.TransactionId))
            {
                throw new ArgumentException("TransactionId must be specified", nameof(itemTransactionState));
            }

            if (!itemTransactionState.LastUpdatedDate.HasValue)
            {
                throw new ArgumentException("LastUpdatedDate must be specified", nameof(itemTransactionState));
            }

            var itemExists = $"{string.Join(" AND ", GetKeyPlaceholders(itemTransactionState.Key).Select(k => $"attribute_exists({k})"))}";
            var itemNotExists = $"{string.Join(" AND ", GetKeyPlaceholders(itemTransactionState.Key).Select(k => $"attribute_not_exists({k})"))}";
            var itemLockedByUs = $"#{ItemAttributeName.TXID.Value} = :{ItemAttributeName.TXID.Value}";
            var itemNotLockedByAny = $"attribute_not_exists(#{ItemAttributeName.TXID.Value})";

            var itemAppliedCondition = itemTransactionState.IsApplied
                ? $"attribute_exists(#{ItemAttributeName.APPLIED.Value})"
                : $"attribute_not_exists(#{ItemAttributeName.APPLIED.Value})";

            var itemTransientCondition = itemTransactionState.IsTransient
                ? $"attribute_exists(#{ItemAttributeName.TRANSIENT.Value})"
                : $"attribute_not_exists(#{ItemAttributeName.TRANSIENT.Value})";

            if (exists)
            {
                return new TransactWriteItem
                {
                    Update = new Update
                    {
                        TableName = itemTransactionState.Key.TableName,
                        Key = itemTransactionState.Key.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                        ConditionExpression = $"({itemExists}) AND {itemAppliedCondition} AND {itemTransientCondition} AND ({itemNotLockedByAny} OR {itemLockedByUs})",
                        UpdateExpression = $"SET #{ItemAttributeName.TXID.Value} = :{ItemAttributeName.TXID.Value}, #{ItemAttributeName.DATE.Value} = :{ItemAttributeName.DATE.Value}",
                        ExpressionAttributeNames = WithKeyNames(
                            itemTransactionState.Key, ItemAttributeName.Values.ToDictionary(k => $"#{k.Value}", v => v.Value)),
                        ExpressionAttributeValues = new Dictionary<string, AttributeValue>
                            {
                                {$":{ItemAttributeName.TXID.Value}", AttributeValueFactory.CreateS(itemTransactionState.TransactionId)},
                                {$":{ItemAttributeName.DATE.Value}", AttributeValueFactory.CreateN(itemTransactionState.LastUpdatedDate.Value.Ticks.ToString(CultureInfo.InvariantCulture))},
                            },
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            return new TransactWriteItem
            {
                Put = new Put
                {
                    TableName = itemTransactionState.Key.TableName,
                    Item = itemTransactionState
                        .Key.Key.Items
                        .Select(kv => new KeyValuePair<string, AttributeValue>(kv.Key, kv.Value.ToAttributeValue()))
                        .Concat([
                            new KeyValuePair<string, AttributeValue>(ItemAttributeName.TXID.Value, AttributeValueFactory.CreateS(itemTransactionState.TransactionId)),
                            new KeyValuePair<string, AttributeValue>(ItemAttributeName.DATE.Value, AttributeValueFactory.CreateN(itemTransactionState.LastUpdatedDate.Value.Ticks.ToString(CultureInfo.InvariantCulture))),
                            new KeyValuePair<string, AttributeValue>(ItemAttributeName.TRANSIENT.Value, AttributeValueFactory.CreateS(TransactionConstants.BooleanTrueAttrVal)),
                        ])
                        .ToDictionary(k => k.Key, v => v.Value),
                    ConditionExpression = itemNotExists,
                    ExpressionAttributeNames = WithKeyNames(itemTransactionState.Key, []),
                    ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                }
            };
        }

        // The decision is GuardedRelease in src/Verification/LockDecision.dfy, from which its C# is generated. This only
        // converts to and from it, which LockReleaseConformanceTests checks for every input.
        // The state may be out of date, so every write is conditional on the transaction still holding the lock.
        private static TransactWriteItem? ToReleaseLockTransactWriteItem(
            TransactionId id,
            ItemKey itemKey,
            ItemTransactionState itemTransactionState,
            bool rollback,
            ItemRecord? rollbackImage)
        {
            var decision = Verified.LockDecision.__default.GuardedRelease(
                ToVerifiedAction(itemTransactionState.LockItemRequestAction.RequestAction),
                rollback,
                ToVerifiedSnapshot(id, itemTransactionState),
                rollbackImage != null);

            return decision switch
            {
                Verified.LockDecision.Write_Skip => null,
                Verified.LockDecision.Write_DeleteRow delete => ToReleaseLockDelete(id, itemKey, delete.dtor_ifTransient),
                Verified.LockDecision.Write_Unlock unlock => ToReleaseLockUpdate(id, itemKey, unlock.dtor_ifNotApplied),
                Verified.LockDecision.Write_RestoreImage when rollbackImage != null => ToReleaseLockPut(id, itemKey, rollbackImage),
                Verified.LockDecision.Write_Unsupported => throw new NotSupportedException("Rollback without backup image not supported"),
                _ => throw new UnreachableException("GuardedRelease is proved not to return this"),
            };
        }

        internal static Verified.LockDecision._IAction ToVerifiedAction(RequestAction action)
        {
            return action switch
            {
                RequestAction.Get => Verified.LockDecision.Action.create_Get(),
                RequestAction.ConditionCheck => Verified.LockDecision.Action.create_ConditionCheck(),
                RequestAction.Put => Verified.LockDecision.Action.create_Put(),
                RequestAction.Update => Verified.LockDecision.Action.create_Update(),
                RequestAction.Delete => Verified.LockDecision.Action.create_Delete(),
                _ => throw new NotSupportedException($"Request action {action} not supported"),
            };
        }

        private static Verified.LockDecision._ISnapshot ToVerifiedSnapshot(TransactionId id, ItemTransactionState state)
        {
            var owner = state.TransactionId == null
                ? Verified.LockDecision.Option<Verified.LockDecision._IOwner>.create_None()
                : Verified.LockDecision.Option<Verified.LockDecision._IOwner>.create_Some(
                    state.TransactionId == id.Id
                        ? Verified.LockDecision.Owner.create_Us()
                        : Verified.LockDecision.Owner.create_Them());

            return Verified.LockDecision.Snapshot.create(state.Exists, owner, state.IsApplied, state.IsTransient);
        }

        private static TransactWriteItem ToReleaseLockDelete(TransactionId id, ItemKey itemKey, bool ifTransient)
        {
            var names = new Dictionary<string, string> {
                { $"#{ItemAttributeName.TXID.Value}", ItemAttributeName.TXID.Value }
            };

            var condition = $"#{ItemAttributeName.TXID.Value} = :{ItemAttributeName.TXID.Value}_expected";
            if (ifTransient)
            {
                names.Add($"#{ItemAttributeName.TRANSIENT.Value}", ItemAttributeName.TRANSIENT.Value);
                condition += $" AND attribute_exists(#{ItemAttributeName.TRANSIENT.Value})";
            }

            return new TransactWriteItem
            {
                Delete = new Delete
                {
                    TableName = itemKey.TableName,
                    Key = itemKey.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                    ConditionExpression = condition,
                    ExpressionAttributeNames = names,
                    ExpressionAttributeValues = new Dictionary<string, AttributeValue> {
                        { $":{ItemAttributeName.TXID.Value}_expected", AttributeValueFactory.CreateS(id.Id)},
                    }
                }
            };
        }

        private static TransactWriteItem ToReleaseLockPut(TransactionId id, ItemKey itemKey, ItemRecord rollbackImage)
        {
            return new TransactWriteItem
            {
                Put = new Put
                {
                    TableName = itemKey.TableName,
                    Item = rollbackImage.AttributeValues.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                    ConditionExpression = $"#{ItemAttributeName.TXID.Value} = :{ItemAttributeName.TXID.Value}_expected",
                    ExpressionAttributeNames = new Dictionary<string, string> {
                        { $"#{ItemAttributeName.TXID.Value}", ItemAttributeName.TXID.Value }
                    },
                    ExpressionAttributeValues = new Dictionary<string, AttributeValue> {
                        { $":{ItemAttributeName.TXID.Value}_expected", AttributeValueFactory.CreateS(id.Id)},
                    }
                }
            };
        }

        private static TransactWriteItem ToReleaseLockUpdate(TransactionId id, ItemKey itemKey, bool ifNotApplied)
        {
            var notAppliedCondition = ifNotApplied
                ? $" AND attribute_not_exists(#{ItemAttributeName.APPLIED.Value})"
                : string.Empty;

            return new TransactWriteItem
            {
                Update = new Update
                {
                    TableName = itemKey.TableName,
                    Key = itemKey.Key.Items.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue()),
                    ConditionExpression = $"#{ItemAttributeName.TXID.Value} = :{ItemAttributeName.TXID.Value}_expected{notAppliedCondition}",
                    UpdateExpression = $"REMOVE {string.Join(", ", ItemAttributeName.Values.Select(v => $"#{v.Value}"))}",
                    ExpressionAttributeNames = ItemAttributeName.Values.ToDictionary(k => $"#{k.Value}", v => v.Value),
                    ExpressionAttributeValues = new Dictionary<string, AttributeValue> {
                        { $":{ItemAttributeName.TXID.Value}_expected", AttributeValueFactory.CreateS(id.Id)},
                    }
                }
            };
        }
    }
}
