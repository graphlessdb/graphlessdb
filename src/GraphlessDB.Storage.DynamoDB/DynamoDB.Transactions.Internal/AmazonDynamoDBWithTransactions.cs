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
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;
using GraphlessDB.DynamoDB.Transactions.Storage;
using GraphlessDB.Linq;
using GraphlessDB.Threading;
using Microsoft.Extensions.Options;
using Decision = GraphlessDB.Verified.TransactionDecision;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    public sealed class AmazonDynamoDBWithTransactions(
        IOptionsSnapshot<AmazonDynamoDBOptions> options,
        IAmazonDynamoDB amazonDynamoDB,
        IIsolatedGetItemService<UnCommittedIsolationLevelServiceType> unCommittedIsolatedGetItemService,
        IIsolatedGetItemService<CommittedIsolationLevelServiceType> committedIsolatedGetItemService,
        ITransactionStore transactionStore,
        IVersionedItemStore versionedItemStore,
        IItemImageStore itemImageStore,
        IRequestService requestService,
        ITransactionServiceEvents transactionServiceEvents,
        IFullyAppliedRequestService fullyAppliedRequestService) : IAmazonDynamoDBWithTransactions
    {
        // #pragma warning disable CS0649
        //         private static readonly bool s_reRouteRequests;
        // #pragma warning restore CS0649

        public IDynamoDBv2PaginatorFactory Paginators => amazonDynamoDB.Paginators;

        public IClientConfig Config => amazonDynamoDB.Config;

        public async Task<TransactionId> BeginTransactionAsync(CancellationToken cancellationToken)
        {
            var transaction = Transaction.CreateNew();
            await transactionStore.AddAsync(transaction, cancellationToken).ConfigureAwait(false);
            return transaction.GetId();
        }

        public async Task<TransactionId> ResumeTransactionAsync(TransactionId id, CancellationToken cancellationToken)
        {
            var transaction = await transactionStore.GetAsync(id, true, cancellationToken).ConfigureAwait(false);
            var onResumeTransactionFinishAsync = transactionServiceEvents.OnResumeTransactionFinishAsync;
            if (onResumeTransactionFinishAsync != null)
            {
                await onResumeTransactionFinishAsync(id, cancellationToken).ConfigureAwait(false);
            }

            return id;
        }

        public async Task CommitTransactionAsync(
            TransactionId id,
            CancellationToken cancellationToken)
        {
            await CompleteTransactionAsync(id, false, cancellationToken).ConfigureAwait(false);
        }

        public async Task RollbackTransactionAsync(TransactionId id, CancellationToken cancellationToken)
        {
            await CompleteTransactionAsync(id, true, cancellationToken).ConfigureAwait(false);
        }

        // Once the outcome is decided it cannot change, so being unable to clean up is not a failure. Whoever next needs
        // the items does it, or housekeeping. Transactions.tla shows why callers have to be told the outcome instead.
        private async Task CompleteTransactionAsync(
            TransactionId id,
            bool rollback,
            CancellationToken cancellationToken)
        {
            await Retry.RunAsync(async () =>
            {
                var transaction = await transactionStore.GetAsync(id, false, cancellationToken).ConfigureAwait(false);
                try
                {
                    if (!Enum.IsDefined(transaction.State))
                    {
                        throw new TransactionException(transaction.Id, "Unexpected state " + transaction.State);
                    }

                    var processOutstandingRequests = !rollback;
                    transaction = await ProcessTransactionAsync(transaction, processOutstandingRequests, cancellationToken).ConfigureAwait(false);
                    switch (Decision.__default.Complete(transaction.State.ToVerified(), rollback))
                    {
                        case Decision.Completion_Decide:
                            transaction = await transactionStore.UpdateAsync(transaction with
                            {
                                Version = transaction.Version + 1,
                                State = Decision.__default.Decided(rollback).FromVerified()
                            }, cancellationToken).ConfigureAwait(false);

                            await ProcessTransactionAsync(transaction, processOutstandingRequests, cancellationToken).ConfigureAwait(false);
                            return;
                        case Decision.Completion_AsAsked:
                            return;
                        case Decision.Completion_HasCommitted:
                            throw new TransactionCommittedException(transaction.Id, "The transaction is already committed");
                        case Decision.Completion_HasRolledBack:
                            throw new TransactionRolledBackException(id.Id, "The transaction is already rolled back");
                        default:
                            throw new TransactionException(transaction.Id, "Unexpected state " + transaction.State);
                    }
                }
                catch (Exception ex) when (ex is TransactionCommittedException && !rollback)
                {
                    return;
                }
                catch (Exception ex) when (ex is TransactionRolledBackException && rollback)
                {
                    return;
                }
                catch (TransactionException)
                {
                    transaction = await transactionStore.GetAsync(transaction.GetId(), true, cancellationToken).ConfigureAwait(false);
                    throw;
                }
            }, new RetryOptions
            {
                Condition = v => new RetryConditionResponse(
                    v.Exception is TransactionException && Decision.__default.TryAgain(v.RetryAttempt, 3), TimeSpan.Zero)
            }, cancellationToken).ConfigureAwait(false);
        }

        private IIsolatedGetItemService GetIsolatedGetItemService(IsolationLevel isolationLevel)
        {
            return isolationLevel switch
            {
                IsolationLevel.UnCommitted => unCommittedIsolatedGetItemService,
                IsolationLevel.Committed => committedIsolatedGetItemService,
                _ => throw new ArgumentException("Unrecognized isolation level: " + isolationLevel),
            };
        }

        // private void BreakLock(string tableName, ImmutableDictionary<string, AttributeValue> item, string transactionId)
        // {
        //     // Breaks an item lock and leaves the item intact, leaving an item in an unknown state.  Only works if the owning transaction
        //     // does not exist.
        //     //
        //     //   1) It could leave an item that should not exist (was inserted only for obtaining the lock)
        //     //   2) It could replace the item with an old copy of the item from an unknown previous transaction
        //     //   3) A request from an earlier transaction could be applied a second time
        //     //   4) Other conditions of this nature
        //     _logger.LogWarning("Breaking a lock on table " + tableName + " for transaction " + transactionId + " for item " + item + ".  This will leave the item in an unknown state");
        //     UnlockItemUnsafe(tableName, item, transactionId);
        // }

        public async Task<RunHouseKeepingResponse> RunHouseKeepingAsync(RunHouseKeepingRequest request, CancellationToken cancellationToken)
        {
            var transactions = await transactionStore.ListAsync(request.Limit, t => !GetHouseKeeping(request, t).is_Leave, cancellationToken).ConfigureAwait(false);
            var transactionResponses = await Task.WhenAll(transactions.Select(transaction => TryRunHouseKeepingAsync(request, transaction, cancellationToken))).ConfigureAwait(false);
            return new RunHouseKeepingResponse([.. transactionResponses]);
        }

        private static Decision._IHousekeeping GetHouseKeeping(RunHouseKeepingRequest request, Transaction transaction)
        {
            return GetHouseKeeping(
                request, transaction, DateTime.UtcNow - transaction.LastUpdateDateTime >= request.DeleteAfterDuration);
        }

        private static Decision._IHousekeeping GetHouseKeeping(RunHouseKeepingRequest request, Transaction transaction, bool removable)
        {
            var age = DateTime.UtcNow - transaction.LastUpdateDateTime;
            return Decision.__default.KeepHouse(transaction.State.ToVerified(), removable, age > request.RollbackAfterDuration);
        }

        [SuppressMessage("Design", "CA1031:Do not catch general exception types", Justification = "The exception is returned, so that one transaction that fails does not stop the others from being cleaned up.")]
        private async Task<HouseKeepTransactionResponse> TryRunHouseKeepingAsync(RunHouseKeepingRequest request, Transaction transaction, CancellationToken cancellationToken)
        {
            try
            {
                if (!Enum.IsDefined(transaction.State))
                {
                    throw new TransactionAssertionException(transaction.Id, "Unexpected state in transaction: " + transaction.State);
                }

                // Its age is checked when it is removed, after reading it again
                switch (GetHouseKeeping(request, transaction, removable: true))
                {
                    case Decision.Housekeeping_Remove:
                        var removed = await transactionStore.TryRemoveAsync(transaction.GetId(), request.DeleteAfterDuration, cancellationToken).ConfigureAwait(false);
                        return new HouseKeepTransactionResponse(transaction, removed ? HouseKeepTransactionAction.Removed : HouseKeepTransactionAction.None, null);
                    case Decision.Housekeeping_Finish:
                        return await FinishTransactionAsync(transaction, cancellationToken).ConfigureAwait(false);
                    default:
                        return new HouseKeepTransactionResponse(transaction, HouseKeepTransactionAction.None, null);
                }
            }
            catch (Exception ex)
            {
                return new HouseKeepTransactionResponse(transaction, HouseKeepTransactionAction.None, ex);
            }
        }

        // Rolls the transaction back, unless it has been decided that it commits, in which case the commit is finished
        private async Task<HouseKeepTransactionResponse> FinishTransactionAsync(Transaction transaction, CancellationToken cancellationToken)
        {
            var action = HouseKeepTransactionAction.RolledBack;
            try
            {
                await RollbackTransactionAsync(transaction.GetId(), cancellationToken).ConfigureAwait(false);
            }
            catch (TransactionCommittedException)
            {
                action = HouseKeepTransactionAction.Committed;
            }
            catch (TransactionCompletedException)
            {
                // Transaction is already completed, ignore
            }

            try
            {
                var latest = await transactionStore.GetAsync(transaction.GetId(), false, cancellationToken).ConfigureAwait(false);
                if (Decision.__default.NeedsTidying(latest.State.ToVerified()))
                {
                    // Tidying up failed. Doing it again here, rather than hiding it, reports why if it still fails.
                    await TidyUpAsync(latest, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is TransactionNotFoundException or TransactionCompletedException)
            {
                // Another process has tidied up
            }

            return new HouseKeepTransactionResponse(transaction, action, null);
        }

        private async Task ProcessOutstandingRequestsAsync(Transaction transaction, CancellationToken cancellationToken)
        {
            foreach (var request in transaction.Requests)
            {
                if (!await fullyAppliedRequestService.IsFullyAppliedAsync(new TransactionVersion(transaction.Id, request.Id), cancellationToken).ConfigureAwait(false))
                {
                    await ProcessRequestAsync(transaction, request.GetRequest(), request.Id, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        private async Task<ImmutableDictionary<ItemKey, ItemTransactionState>> AcquireItemLocksAsync(
            Transaction transaction,
            AmazonDynamoDBRequest request,
            CancellationToken cancellationToken)
        {
            try
            {
                return await versionedItemStore.AcquireLocksAsync(transaction, request, cancellationToken).ConfigureAwait(false);
            }
            catch (TransactionConflictedException ex)
            {
                await ProcessTransactionConflictAsync(transaction.GetId(), ex, cancellationToken).ConfigureAwait(false);
            }

            // Re attempt after lock release
            return await versionedItemStore.AcquireLocksAsync(transaction, request, cancellationToken).ConfigureAwait(false);
        }

        private async Task ProcessTransactionConflictAsync(TransactionId id, TransactionConflictedException ex, CancellationToken cancellationToken)
        {
            await Task.WhenAll(ex
                .ConflictingItems
                .GroupBy(v => v.TransactionStateValue.TransactionId ?? throw new InvalidOperationException("Expected non null transaction id"))
                .Select(async conflictingItemsByTransactionId =>
                {
                    try
                    {
                        // Attempt to rollback / commit the entire other transaction
                        var owningTransactionId = new TransactionId(conflictingItemsByTransactionId.Key);
                        await ResumeTransactionAsync(owningTransactionId, cancellationToken).ConfigureAwait(false);
                        var owningTransaction = await transactionStore.GetAsync(owningTransactionId, true, cancellationToken).ConfigureAwait(false);

                        // NOTE: Don't process an recently updated transaction as it would be half way through
                        var resolution = Decision.__default.Resolve(owningTransaction.State.ToVerified(), IsStale(owningTransaction));
                        if (!resolution.is_LeaveAlone)
                        {
                            await CompleteTransactionAsync(owningTransactionId, resolution.is_RollBack, cancellationToken).ConfigureAwait(false);
                        }
                    }
                    catch (TransactionCompletedException)
                    {
                        // Other transaction was already completed, carry on...
                    }
                    catch (TransactionNotFoundException)
                    {
                        // No transaction to rollback, release lock on individual item and carry on...
                        var owningTransaction = new TransactionId(conflictingItemsByTransactionId.Key);

                        var itemKeys = conflictingItemsByTransactionId
                            .Select(v => v.ItemKey)
                            .ToImmutableList();

                        var itemTransactionStatesByKey = conflictingItemsByTransactionId
                            .ToImmutableDictionary(
                                k => k.ItemKey,
                                v => ItemTransactionState.Create(v.ItemKey, v.TransactionStateValue, new LockedItemRequestAction(v.ItemKey, 1, RequestAction.Get)));

                        try
                        {
                            await versionedItemStore.ReleaseLocksAsync(
                                id,
                                owningTransaction,
                                itemKeys,
                                true,
                                itemTransactionStatesByKey,
                                [],
                                cancellationToken).ConfigureAwait(false);
                        }
                        catch (TransactionCanceledException)
                        {
                            // Another process has released it, or is about to. The reasons are not about the caller's conditions,
                            // and trying to lock the items again tells whether they are free.
                        }
                    }
                })).ConfigureAwait(false);
        }

        public Task<GetItemResponse> GetItemAsync(GetItemRequest request, CancellationToken cancellationToken = default)
        {
            return GetItemAsync(IsolationLevel.UnCommitted, request, cancellationToken);
        }

        public async Task<GetItemResponse> GetItemAsync(TransactionId id, GetItemRequest request, CancellationToken cancellationToken)
        {
            // if (s_reRouteRequests)
            // {
            //     var resp = await TransactGetItemsAsync(id, new TransactGetItemsRequest
            //     {
            //         TransactItems = [
            //             new() {
            //                 Get = new Get{
            //                     TableName = request.TableName,
            //                     Key = request.Key,
            //                     ProjectionExpression = request.ProjectionExpression,
            //                     ExpressionAttributeNames = request.ExpressionAttributeNames,
            //                 }
            //             }
            //         ]
            //     }, cancellationToken);

            //     return new GetItemResponse
            //     {
            //         Item = resp.Responses.First().Item,
            //         IsItemSet = resp.Responses.First().Item.Count > 0,
            //     };
            // }

            var processResponse = await ProcessRequestAsync(id, request, cancellationToken).ConfigureAwait(false);
            return (GetItemResponse)processResponse.AmazonWebServiceResponse;
        }

        public async Task<GetItemResponse> GetItemAsync(IsolationLevel isolationLevel, GetItemRequest request, CancellationToken cancellationToken = default)
        {
            ValidateRequest(request);
            return await GetIsolatedGetItemService(isolationLevel).GetItemAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public async Task<BatchGetItemResponse> BatchGetItemAsync(IsolationLevel isolationLevel, BatchGetItemRequest request, CancellationToken cancellationToken = default)
        {
            ValidateRequest(request);
            return await GetIsolatedGetItemService(isolationLevel).BatchGetItemAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public async Task<TransactGetItemsResponse> TransactGetItemsAsync(IsolationLevel isolationLevel, TransactGetItemsRequest request, CancellationToken cancellationToken = default)
        {
            ValidateRequest(request);
            return await GetIsolatedGetItemService(isolationLevel).TransactGetItemsAsync(request, cancellationToken).ConfigureAwait(false);
        }

        public Task<PutItemResponse> PutItemAsync(PutItemRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.PutItemAsync(request, cancellationToken);
        }

        public async Task<PutItemResponse> PutItemAsync(TransactionId id, PutItemRequest request, CancellationToken cancellationToken = default)
        {
            // if (s_reRouteRequests)
            // {
            //     var resp = await ProcessRequestAsync(id, new TransactWriteItemsRequest
            //     {
            //         TransactItems = [
            //             new() {
            //                 Put = new Put{
            //                     TableName = request.TableName,
            //                     Item = request.Item,
            //                     ConditionExpression = request.ConditionExpression,
            //                     ExpressionAttributeNames = request.ExpressionAttributeNames,
            //                     ExpressionAttributeValues = request.ExpressionAttributeValues
            //                 }
            //             }
            //         ]
            //     }, cancellationToken);

            //     if (request.ReturnValues == null || request.ReturnValues == ReturnValue.NONE)
            //     {
            //         return new PutItemResponse();
            //     }

            //     var itemTransactionState = resp.ItemTransactionStates.Values.Single();
            //     if (request.ReturnValues == ReturnValue.ALL_OLD && itemTransactionState.IsTransient)
            //     {
            //         return new PutItemResponse();
            //     }

            //     if (request.ReturnValues == ReturnValue.ALL_OLD)
            //     {
            //         return new PutItemResponse
            //         {
            //             Attributes = resp.ItemsToBackupByKey.Values.Single().AttributeValues.ToDictionary(k => k.Key, v => v.Value.ToAttributeValue())
            //         };
            //     }

            //     throw new NotSupportedException();
            // }

            var processResponse = await ProcessRequestAsync(id, request, cancellationToken).ConfigureAwait(false);
            return (PutItemResponse)processResponse.AmazonWebServiceResponse;
        }

        public Task<UpdateItemResponse> UpdateItemAsync(UpdateItemRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateItemAsync(request, cancellationToken);
        }

        public async Task<UpdateItemResponse> UpdateItemAsync(TransactionId id, UpdateItemRequest request, CancellationToken cancellationToken)
        {
            // if (s_reRouteRequests)
            // {
            //     var resp = await ProcessRequestAsync(id, new TransactWriteItemsRequest
            //     {
            //         TransactItems = [
            //             new() {
            //                 Update = new Update {
            //                     TableName = request.TableName,
            //                     Key = request.Key,
            //                     ConditionExpression = request.ConditionExpression,
            //                     UpdateExpression = request.UpdateExpression,
            //                     ExpressionAttributeNames = request.ExpressionAttributeNames,
            //                     ExpressionAttributeValues = request.ExpressionAttributeValues
            //                 }
            //             }
            //         ]
            //     }, cancellationToken);

            //     if (request.ReturnValues == null || request.ReturnValues == ReturnValue.NONE)
            //     {
            //         return new UpdateItemResponse();
            //     }

            //     if (request.ReturnValues == ReturnValue.ALL_NEW)
            //     {
            //         var getAllNewResponse = await amazonDynamoDB.GetItemAsync(new GetItemRequest
            //         {
            //             TableName = request.TableName,
            //             Key = request.Key,
            //             ConsistentRead = true,
            //         }, cancellationToken);

            //         return new UpdateItemResponse
            //         {
            //             Attributes = getAllNewResponse
            //                 .Item
            //                 .Where(i => !ItemAttributeName.Values.Contains(new ItemAttributeName(i.Key)))
            //                 .ToDictionary(k => k.Key, v => v.Value)
            //         };
            //     }

            //     var itemTransactionState = resp.ItemTransactionStates.Values.Single();
            //     if (request.ReturnValues == ReturnValue.ALL_OLD && itemTransactionState.IsTransient)
            //     {
            //         return new UpdateItemResponse();
            //     }

            //     if (request.ReturnValues == ReturnValue.ALL_OLD)
            //     {
            //         return new UpdateItemResponse
            //         {
            //             Attributes = resp
            //                 .ItemsToBackupByKey
            //                 .Values
            //                 .Single()
            //                 .AttributeValues
            //                 .ToDictionary(k => k.Key, v => v.Value.ToAttributeValue())
            //         };
            //     }

            //     throw new NotSupportedException();
            // }

            var processResponse = await ProcessRequestAsync(id, request, cancellationToken).ConfigureAwait(false);
            return (UpdateItemResponse)processResponse.AmazonWebServiceResponse;
        }

        public Task<DeleteItemResponse> DeleteItemAsync(DeleteItemRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DeleteItemAsync(request, cancellationToken);
        }

        public async Task<DeleteItemResponse> DeleteItemAsync(TransactionId id, DeleteItemRequest request, CancellationToken cancellationToken)
        {
            // if (s_reRouteRequests)
            // {
            //     var resp = await ProcessRequestAsync(id, new TransactWriteItemsRequest
            //     {
            //         TransactItems = [
            //             new() {
            //                 Delete = new Delete{
            //                     TableName = request.TableName,
            //                     Key = request.Key,
            //                     ConditionExpression = request.ConditionExpression,
            //                     ExpressionAttributeNames = request.ExpressionAttributeNames,
            //                     ExpressionAttributeValues = request.ExpressionAttributeValues
            //                 }
            //             }
            //         ]
            //     }, cancellationToken);

            //     if (request.ReturnValues == null || request.ReturnValues == ReturnValue.NONE || request.ReturnValues == ReturnValue.ALL_NEW)
            //     {
            //         return new DeleteItemResponse();
            //     }

            //     var itemTransactionState = resp.ItemTransactionStates.Values.Single();
            //     if (request.ReturnValues == ReturnValue.ALL_OLD && itemTransactionState.IsTransient)
            //     {
            //         return new DeleteItemResponse();
            //     }

            //     if (request.ReturnValues == ReturnValue.ALL_OLD)
            //     {
            //         return new DeleteItemResponse
            //         {
            //             Attributes = resp
            //                 .ItemsToBackupByKey
            //                 .Values
            //                 .Single()
            //                 .AttributeValues
            //                 .ToDictionary(k => k.Key, v => v.Value.ToAttributeValue())
            //         };
            //     }

            //     throw new NotSupportedException();
            // }

            var processResponse = await ProcessRequestAsync(id, request, cancellationToken).ConfigureAwait(false);
            return (DeleteItemResponse)processResponse.AmazonWebServiceResponse;
        }

        public async Task<TransactGetItemsResponse> TransactGetItemsAsync(
            TransactionId id,
            TransactGetItemsRequest request,
            CancellationToken cancellationToken = default)
        {
            var processResponse = await ProcessRequestAsync(id, request, cancellationToken).ConfigureAwait(false);
            return (TransactGetItemsResponse)processResponse.AmazonWebServiceResponse;
        }

        private bool IsStale(Transaction transaction)
        {
            return (transaction.LastUpdateDateTime + options.Value.TransactionStaleDuration) < DateTime.UtcNow;
        }

        private async Task<ApplyRequestResponse> ProcessRequestAsync(
           TransactionId id,
           AmazonDynamoDBRequest request,
           CancellationToken cancellationToken = default)
        {
            ValidateRequest(request);
            var transaction = await transactionStore.GetAsync(id, false, cancellationToken).ConfigureAwait(false);
            switch (transaction.State)
            {
                case TransactionState.Active:
                    transaction = await Retry.RunAsync(async () =>
                    {
                        try
                        {
                            transaction = await ProcessTransactionAsync(transaction, true, cancellationToken).ConfigureAwait(false);
                            await ValidateAppendRequestAsync(transaction, request, cancellationToken).ConfigureAwait(false);
                            return await transactionStore.AppendRequestAsync(transaction, request, cancellationToken).ConfigureAwait(false);
                        }
                        catch (TransactionException)
                        {
                            transaction = await transactionStore.GetAsync(transaction.GetId(), true, cancellationToken).ConfigureAwait(false);
                            throw;
                        }
                    }, new RetryOptions
                    {
                        Condition = v => new RetryConditionResponse(
                            v.Exception is TransactionException && Decision.__default.TryAgain(v.RetryAttempt, 3), TimeSpan.Zero)
                    }, cancellationToken).ConfigureAwait(false);

                    var requestId = transaction.Version;
                    return await Retry.RunAsync(async () =>
                    {
                        try
                        {
                            return await ProcessRequestAsync(transaction, request, requestId, cancellationToken).ConfigureAwait(false);
                        }
                        catch (TransactionException)
                        {
                            transaction = await transactionStore.GetAsync(transaction.GetId(), true, cancellationToken).ConfigureAwait(false);
                            throw;
                        }
                    }, new RetryOptions
                    {
                        Condition = v => new RetryConditionResponse(v.Exception is TransactionException && Decision.__default.TryAgain(v.RetryAttempt, 3), TimeSpan.Zero)
                    }, cancellationToken).ConfigureAwait(false);
                case TransactionState.Committed:
                    throw new TransactionCommittedException(transaction.Id, "The transaction already committed");
                case TransactionState.RolledBack:
                    throw new TransactionRolledBackException(transaction.Id, "The transaction already rolled back");
                case TransactionState.Committing:
                case TransactionState.RollingBack:
                default:
                    throw new TransactionException(transaction.Id, "Unexpected state " + transaction.State);
            }
        }

        private async Task ValidateAppendRequestAsync(Transaction transaction, AmazonDynamoDBRequest request, CancellationToken cancellationToken)
        {
            var held = (await requestService.GetItemRequestActionsAsync(transaction, cancellationToken).ConfigureAwait(false))
                .ToImmutableDictionary(k => k.Key, v => (RequestAction?)v.RequestAction);
            var requested = ImmutableHashSet<ItemKey>.Empty;
            foreach (var next in await requestService.GetItemRequestDetailsAsync(request, cancellationToken).ConfigureAwait(false))
            {
                // DynamoDB does not allow a request to have two operations on one item. It has to be refused before it is
                // added to the transaction, which could otherwise be neither committed nor rolled back.
                if (requested.Contains(next.Key)
                    || RequestService.TryAdd(held.GetValueOrDefault(next.Key), next.RequestAction) == null)
                {
                    throw new DuplicateRequestException();
                }

                requested = requested.Add(next.Key);
            }
        }

        private async Task<ApplyRequestResponse> ProcessRequestAsync(
            Transaction transaction,
            AmazonDynamoDBRequest request,
            int requestId,
            CancellationToken cancellationToken)
        {
            var itemTransactionStatesByKey = await AcquireItemLocksAsync(transaction, request, cancellationToken).ConfigureAwait(false);
            var itemsToBackup = await versionedItemStore.GetItemsToBackupAsync(transaction.GetId(), request, cancellationToken).ConfigureAwait(false);
            var itemsToBackupByKey = itemsToBackup.ToImmutableDictionary(k => k.Key);
            var requestVersion = new TransactionVersion(transaction.Id, requestId);
            try
            {
                await itemImageStore.AddItemImagesAsync(requestVersion, itemsToBackup, cancellationToken).ConfigureAwait(false);
            }
            catch (TransactionCanceledException ex)
            {
                // The reasons are not about the caller's items
                throw new TransactionConflictedException(transaction.Id, [], "Unable to back up the items", ex);
            }

            if (itemTransactionStatesByKey.Values.Any(s => s.IsApplied))
            {
                // The request has been applied before, so its items were backed up then
                var itemImages = await itemImageStore.GetItemImagesAsync(requestVersion, cancellationToken).ConfigureAwait(false);
                itemsToBackupByKey = itemsToBackupByKey.SetItems(itemImages.Select(i => new KeyValuePair<ItemKey, ItemRecord>(i.Key, i)));
            }

            // Check transaction after acquiring locks and backing up images in case another process
            // has committed or rolled it back
            AmazonWebServiceResponse? response;
            try
            {
                transaction = await transactionStore.GetAsync(transaction.GetId(), true, cancellationToken).ConfigureAwait(false);

                transaction = await ProcessTransactionAsync(transaction, false, cancellationToken).ConfigureAwait(false);

                switch (Decision.__default.MarkOf(transaction.State.ToVerified()))
                {
                    case Decision.Mark_Commit:
                        throw new TransactionCommittedException(transaction.Id);
                    case Decision.Mark_Rollback:
                        throw new TransactionRolledBackException(transaction.Id);
                    default:
                        break;
                }

                var applyRequestRequest = new ApplyRequestRequest(
                        transaction,
                        request,
                        requestId,
                        itemTransactionStatesByKey,
                        itemsToBackupByKey);

                response = await versionedItemStore.ApplyRequestAsync(
                    applyRequestRequest,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is TransactionNotFoundException or TransactionRolledBackException)
            {
                // Revert the changes we just made. If another process has committed them instead, they are for it to finish,
                // because a lock may be all there is to say that an item is to be deleted.
                var itemKeys = itemTransactionStatesByKey.Select(v => v.Key).ToImmutableList();
                var rollbackImages = await itemImageStore.GetItemImagesAsync(requestVersion, cancellationToken).ConfigureAwait(false);
                var rollbackImagesByKey = rollbackImages.ToImmutableDictionary(k => k.Key);
                try
                {
                    await versionedItemStore.ReleaseLocksAsync(
                        transaction.GetId(),
                        transaction.GetId(),
                        itemKeys,
                        true,
                        itemTransactionStatesByKey,
                        rollbackImagesByKey,
                        cancellationToken).ConfigureAwait(false);
                }
                catch (Exception releaseException) when (releaseException is TransactionCanceledException or NotSupportedException)
                {
                    // Expected when whoever finished the transaction has already released its locks and deleted its
                    // images. The caller needs to know that the transaction finished, not that there was nothing to do.
                }

                throw;
            }

            var onUpdateFullyAppliedRequestsBeginAsync = transactionServiceEvents.OnUpdateFullyAppliedRequestsBeginAsync;
            if (onUpdateFullyAppliedRequestsBeginAsync != null)
            {
                await onUpdateFullyAppliedRequestsBeginAsync(transaction.GetVersion(), cancellationToken).ConfigureAwait(false);
            }

            // The transaction may have a later version by now, as another process may have added a request
            await fullyAppliedRequestService.SetFullyAppliedAsync(requestVersion, cancellationToken).ConfigureAwait(false);
            return new ApplyRequestResponse(
                transaction,
                response,
                itemTransactionStatesByKey,
                itemsToBackupByKey);
        }

        public async Task<TransactWriteItemsResponse> TransactWriteItemsAsync(
            TransactionId id,
            TransactWriteItemsRequest request,
            CancellationToken cancellationToken = default)
        {
            var response = await ProcessRequestAsync(id, request, cancellationToken).ConfigureAwait(false);
            return (TransactWriteItemsResponse)response.AmazonWebServiceResponse;
        }

        private async Task<Transaction> ProcessTransactionAsync(Transaction transaction, bool processOutstandingRequests, CancellationToken cancellationToken)
        {
            if (Decision.__default.NeedsTidying(transaction.State.ToVerified()))
            {
                try
                {
                    return await TidyUpAsync(transaction, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is TransactionNotFoundException or AmazonServiceException or AmazonClientException or HttpRequestException)
                {
                    // Either another process has finished it, and it has since been removed, or it can be done later
                    return transaction;
                }
            }

            if (transaction.State == TransactionState.Active && processOutstandingRequests)
            {
                await ProcessOutstandingRequestsAsync(transaction, cancellationToken).ConfigureAwait(false);
            }

            // Not a later version, even if one was seen. The next write to the transaction must fail if another
            // process has added a request, because that request may not have been applied.
            return transaction;
        }

        // Releases the locks of a transaction whose outcome is decided, and removes its backups
        private async Task<Transaction> TidyUpAsync(Transaction transaction, CancellationToken cancellationToken)
        {
            var commits = Decision.__default.Commits(transaction.State.ToVerified());
            var rollbackImagesByKey = ImmutableDictionary<ItemKey, ItemRecord>.Empty;
            if (commits)
            {
                if (transactionServiceEvents.OnDoCommitBeginAsync != null)
                {
                    var skip = await transactionServiceEvents.OnDoCommitBeginAsync(transaction.GetId(), cancellationToken).ConfigureAwait(false);
                    if (skip)
                    {
                        return transaction;
                    }
                }
            }
            else
            {
                if (transactionServiceEvents.OnDoRollbackBeginAsync != null)
                {
                    await transactionServiceEvents.OnDoRollbackBeginAsync(transaction.GetId(), cancellationToken).ConfigureAwait(false);
                }

                TransactionAssertionException.TxAssert(TransactionState.RollingBack == transaction.State, transaction.Id, "Transaction state is not " + TransactionState.RollingBack);
                rollbackImagesByKey = (await GetItemImagesAsync(transaction, cancellationToken).ConfigureAwait(false)).ToImmutableDictionary(k => k.Key);
            }

            await versionedItemStore.ReleaseLocksAsync(transaction, !commits, rollbackImagesByKey, cancellationToken).ConfigureAwait(false);
            await itemImageStore.DeleteItemImagesAsync(transaction, cancellationToken).ConfigureAwait(false);
            return await transactionStore.UpdateAsync(transaction with
            {
                Version = transaction.Version + 1,
                State = Decision.__default.Tidied(commits).FromVerified()
            }, cancellationToken).ConfigureAwait(false);
        }

        public Task<BatchGetItemResponse> BatchGetItemAsync(BatchGetItemRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.BatchGetItemAsync(request, cancellationToken);
        }

        public Task<BatchWriteItemResponse> BatchWriteItemAsync(BatchWriteItemRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.BatchWriteItemAsync(request, cancellationToken);
        }

        public Task<QueryResponse> QueryAsync(QueryRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.QueryAsync(request, cancellationToken);
        }

        public Task<ScanResponse> ScanAsync(ScanRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ScanAsync(request, cancellationToken);
        }

        public async Task<TransactGetItemsResponse> TransactGetItemsAsync(TransactGetItemsRequest request, CancellationToken cancellationToken = default)
        {
            // if (request.TransactItems.Count <= _options.Value.TransactionItemCountMaxValue)
            // {
            //     // We can shortcut the batched transactions because this group
            //     // of items fits within the standard dynamodb transaction limit
            //     var transactionId = new TransactionId("QUICK");
            //     var requestWithNoTransactionCondition = WithNoExistingTransactionCondition(request);
            //     try
            //     {
            //         return await InternalTransactWriteItemsAsync(transactionId, requestWithNoTransactionCondition, cancellationToken);
            //     }
            //     catch (TransactionConflictedException ex)
            //     {
            //         await ProcessTransactionConflictAsync(transactionId, ex, cancellationToken);
            //     }

            //     // Re attempt after lock release
            //     return await InternalTransactWriteItemsAsync(transactionId, requestWithNoTransactionCondition, cancellationToken);
            // }

            var transaction = await BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            var responses = new ItemResponse[request.TransactItems.Count];
            try
            {
                var lockOrder = await LockOrder.GetAsync(requestService, request, cancellationToken).ConfigureAwait(false);
                foreach (var batch in lockOrder.ToListBatches(options.Value.TransactGetItemCountMaxValue))
                {
                    var batchTransactGetItemsRequest = new TransactGetItemsRequest
                    {
                        TransactItems = [.. batch.Select(index => request.TransactItems[index])]
                    };

                    TransactGetItemsResponse response;
                    try
                    {
                        response = await TransactGetItemsAsync(transaction, batchTransactGetItemsRequest, cancellationToken).ConfigureAwait(false);
                    }
                    catch (TransactionCanceledException ex)
                    {
                        ex.CancellationReasons = ex.CancellationReasons.InRequestOrder(batch, responses.Length);
                        throw;
                    }

                    foreach (var (index, itemResponse) in batch.Zip(response.Responses))
                    {
                        responses[index] = itemResponse;
                    }
                }

                await CommitTransactionAsync(transaction, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                if (!await IsCommittedAfterFailureAsync(transaction, cancellationToken).ConfigureAwait(false))
                {
                    throw;
                }
            }

            return new TransactGetItemsResponse { Responses = [.. responses] };
        }

        public async Task<TransactWriteItemsResponse> TransactWriteItemsAsync(
            TransactWriteItemsRequest request,
            CancellationToken cancellationToken = default)
        {
            if (Decision.__default.IsQuick(
                options.Value.QuickTransactionsEnabled, request.TransactItems.Count, options.Value.TransactWriteItemCountMaxValue))
            {
                // We can shortcut the batched transactions because this group
                // of items fits within the standard dynamodb transaction limit
                var transactionId = new TransactionId("QUICK");
                var requestWithNoTransactionCondition = WithNoExistingTransactionCondition(request);
                try
                {
                    return await InternalTransactWriteItemsAsync(transactionId, request, requestWithNoTransactionCondition, cancellationToken).ConfigureAwait(false);
                }
                catch (TransactionConflictedException ex)
                {
                    await ProcessTransactionConflictAsync(transactionId, ex, cancellationToken).ConfigureAwait(false);
                }

                // Re attempt after lock release
                return await InternalTransactWriteItemsAsync(transactionId, request, requestWithNoTransactionCondition, cancellationToken).ConfigureAwait(false);
            }

            var transaction = await BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var lockOrder = await LockOrder.GetAsync(requestService, request, cancellationToken).ConfigureAwait(false);
                foreach (var batch in lockOrder.ToListBatches(options.Value.TransactWriteItemCountMaxValue))
                {
                    var batchTransactWriteItemsRequest = new TransactWriteItemsRequest
                    {
                        TransactItems = [.. batch.Select(index => request.TransactItems[index])]
                    };

                    try
                    {
                        await TransactWriteItemsAsync(transaction, batchTransactWriteItemsRequest, cancellationToken).ConfigureAwait(false);
                    }
                    catch (TransactionCanceledException ex)
                    {
                        ex.CancellationReasons = ex.CancellationReasons.InRequestOrder(batch, request.TransactItems.Count);
                        throw;
                    }
                }

                await CommitTransactionAsync(transaction, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                if (!await IsCommittedAfterFailureAsync(transaction, cancellationToken).ConfigureAwait(false))
                {
                    throw;
                }
            }

            return new TransactWriteItemsResponse();
        }

        // Rolls the transaction back, unless it turns out that it committed, for example if the response was lost
        private async Task<bool> IsCommittedAfterFailureAsync(TransactionId id, CancellationToken cancellationToken)
        {
            try
            {
                await RollbackTransactionAsync(id, cancellationToken).ConfigureAwait(false);
                return false;
            }
            catch (TransactionCommittedException)
            {
                return true;
            }
        }

        private async Task<TransactWriteItemsResponse> InternalTransactWriteItemsAsync(
            TransactionId id,
            TransactWriteItemsRequest requested,
            TransactWriteItemsRequest request,
            CancellationToken cancellationToken)
        {
            try
            {
                return await amazonDynamoDB.TransactWriteItemsAsync(request, cancellationToken).ConfigureAwait(false);
            }
            catch (TransactionCanceledException ex)
            {
                var conflictedException = await TryGetTransactionConflictedExceptionAsync(
                    id, ex, request, cancellationToken).ConfigureAwait(false);

                if (conflictedException != null)
                {
                    throw conflictedException;
                }

                // They were all asked for, to find out if any were locked
                foreach (var (item, reason) in requested.TransactItems.Zip(ex.CancellationReasons).Where(r => !r.First.ReturnsFailedItem()))
                {
                    reason.Item = [];
                }

                throw;
            }
        }

        private async Task<TransactionConflictedException?> TryGetTransactionConflictedExceptionAsync(
            TransactionId id, TransactionCanceledException ex,
            AmazonDynamoDBRequest request, CancellationToken cancellationToken)
        {
            var itemRequestDetails = await requestService.GetItemRequestDetailsAsync(request, cancellationToken).ConfigureAwait(false);

            var failedItems = ex
                .CancellationReasons
                .Select((c, i) =>
                {
                    if (c.Code == "ConditionalCheckFailed")
                    {
                        var itemKey = itemRequestDetails[i].Key;
                        return versionedItemStore.GetItemRecordAndTransactionState(itemKey, c.Item);
                    }

                    return null;
                })
                .WhereNotNull()
                .ToImmutableList();

            var failedItemsByKey = failedItems
                .ToImmutableDictionary(k => k.ItemResponse.Key);

            var conflictedItems = failedItems
                .Where(v => v.TransactionStateValue.TransactionId != null)
                .Select(v => new TransactionConflictItem(
                    v.ItemResponse.Key,
                    v.ItemResponse,
                    v.TransactionStateValue))
                .ToImmutableList();

            if (!conflictedItems.IsEmpty)
            {
                return new TransactionConflictedException(id.Id, conflictedItems);
            }

            return null;
        }

        // Failed items are always returned, because they show whether a lock was the cause
        private static TransactWriteItemsRequest WithNoExistingTransactionCondition(TransactWriteItemsRequest request)
        {
            return new TransactWriteItemsRequest
            {
                ClientRequestToken = request.ClientRequestToken,
                ReturnConsumedCapacity = request.ReturnConsumedCapacity,
                ReturnItemCollectionMetrics = request.ReturnItemCollectionMetrics,
                TransactItems = [.. request.TransactItems.Select(WithNoExistingTransactionCondition)]
            };
        }

        private static TransactWriteItem WithNoExistingTransactionCondition(TransactWriteItem transactWriteItem)
        {
            if (transactWriteItem.Delete != null)
            {
                return new TransactWriteItem
                {
                    Delete = new Delete
                    {
                        TableName = transactWriteItem.Delete.TableName,
                        Key = transactWriteItem.Delete.Key,
                        ConditionExpression = WithNotLocked(transactWriteItem.Delete.ConditionExpression),
                        ExpressionAttributeNames = transactWriteItem
                            .Delete
                            .ExpressionAttributeNames
                            .Concat([
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TXID.Value}", ItemAttributeName.TXID.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.APPLIED.Value}", ItemAttributeName.APPLIED.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TRANSIENT.Value}", ItemAttributeName.TRANSIENT.Value),
                            ])
                            .ToDictionary(k => k.Key, v => v.Value),
                        ExpressionAttributeValues = transactWriteItem.Delete.ExpressionAttributeValues,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            if (transactWriteItem.ConditionCheck != null)
            {
                return new TransactWriteItem
                {
                    ConditionCheck = new ConditionCheck
                    {
                        TableName = transactWriteItem.ConditionCheck.TableName,
                        Key = transactWriteItem.ConditionCheck.Key,
                        ConditionExpression = WithNotLocked(transactWriteItem.ConditionCheck.ConditionExpression),
                        ExpressionAttributeNames = transactWriteItem
                            .ConditionCheck
                            .ExpressionAttributeNames
                            .Concat([
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TXID.Value}", ItemAttributeName.TXID.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.APPLIED.Value}", ItemAttributeName.APPLIED.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TRANSIENT.Value}", ItemAttributeName.TRANSIENT.Value),
                            ])
                            .ToDictionary(k => k.Key, v => v.Value),
                        ExpressionAttributeValues = transactWriteItem.ConditionCheck.ExpressionAttributeValues,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            if (transactWriteItem.Put != null)
            {
                return new TransactWriteItem
                {
                    Put = new Put
                    {
                        TableName = transactWriteItem.Put.TableName,
                        Item = transactWriteItem.Put.Item,
                        ConditionExpression = WithNotLocked(transactWriteItem.Put.ConditionExpression),
                        ExpressionAttributeNames = transactWriteItem
                            .Put
                            .ExpressionAttributeNames
                            .Concat([
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TXID.Value}", ItemAttributeName.TXID.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.APPLIED.Value}", ItemAttributeName.APPLIED.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TRANSIENT.Value}", ItemAttributeName.TRANSIENT.Value),
                            ])
                            .ToDictionary(k => k.Key, v => v.Value),
                        ExpressionAttributeValues = transactWriteItem.Put.ExpressionAttributeValues,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            if (transactWriteItem.Update != null)
            {
                return new TransactWriteItem
                {
                    Update = new Update
                    {
                        TableName = transactWriteItem.Update.TableName,
                        Key = transactWriteItem.Update.Key,
                        ConditionExpression = WithNotLocked(transactWriteItem.Update.ConditionExpression),
                        UpdateExpression = transactWriteItem.Update.UpdateExpression,
                        ExpressionAttributeNames = transactWriteItem
                            .Update
                            .ExpressionAttributeNames
                            .Concat([
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TXID.Value}", ItemAttributeName.TXID.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.APPLIED.Value}", ItemAttributeName.APPLIED.Value),
                                new KeyValuePair<string, string>($"#{ItemAttributeName.TRANSIENT.Value}", ItemAttributeName.TRANSIENT.Value),
                            ])
                            .ToDictionary(k => k.Key, v => v.Value),
                        ExpressionAttributeValues = transactWriteItem.Update.ExpressionAttributeValues,
                        ReturnValuesOnConditionCheckFailure = ReturnValuesOnConditionCheckFailure.ALL_OLD,
                    }
                };
            }

            throw new NotSupportedException();
        }

        private static string WithNotLocked(string? conditionExpression)
        {
            var notLocked = string.Join(
                " AND ",
                $"attribute_not_exists(#{ItemAttributeName.TXID.Value})",
                $"attribute_not_exists(#{ItemAttributeName.APPLIED.Value})",
                $"attribute_not_exists(#{ItemAttributeName.TRANSIENT.Value})");

            // The brackets matter, as otherwise an OR in the condition would allow a write to a locked item
            return string.IsNullOrWhiteSpace(conditionExpression)
                ? notLocked
                : $"({conditionExpression}) AND {notLocked}";
        }

        public Task<BatchExecuteStatementResponse> BatchExecuteStatementAsync(BatchExecuteStatementRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.BatchExecuteStatementAsync(request, cancellationToken);
        }

        public Task<ExecuteStatementResponse> ExecuteStatementAsync(ExecuteStatementRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ExecuteStatementAsync(request, cancellationToken);
        }

        public Task<ExecuteTransactionResponse> ExecuteTransactionAsync(ExecuteTransactionRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ExecuteTransactionAsync(request, cancellationToken);
        }

        public Task<BatchGetItemResponse> BatchGetItemAsync(Dictionary<string, KeysAndAttributes> requestItems, ReturnConsumedCapacity returnConsumedCapacity, CancellationToken cancellationToken = default)
        {
            return BatchGetItemAsync(new BatchGetItemRequest { RequestItems = requestItems, ReturnConsumedCapacity = returnConsumedCapacity }, cancellationToken);
        }

        public Task<BatchGetItemResponse> BatchGetItemAsync(Dictionary<string, KeysAndAttributes> requestItems, CancellationToken cancellationToken = default)
        {
            return BatchGetItemAsync(new BatchGetItemRequest { RequestItems = requestItems }, cancellationToken);
        }

        public Task<BatchWriteItemResponse> BatchWriteItemAsync(Dictionary<string, List<WriteRequest>> requestItems, CancellationToken cancellationToken = default)
        {
            return BatchWriteItemAsync(new BatchWriteItemRequest { RequestItems = requestItems }, cancellationToken);
        }

        public Task<DeleteItemResponse> DeleteItemAsync(string tableName, Dictionary<string, AttributeValue> key, CancellationToken cancellationToken = default)
        {
            return DeleteItemAsync(new DeleteItemRequest { TableName = tableName, Key = key }, cancellationToken);
        }

        public Task<DeleteItemResponse> DeleteItemAsync(string tableName, Dictionary<string, AttributeValue> key, ReturnValue returnValues, CancellationToken cancellationToken = default)
        {
            return DeleteItemAsync(new DeleteItemRequest { TableName = tableName, Key = key, ReturnValues = returnValues }, cancellationToken);
        }

        public Task<GetItemResponse> GetItemAsync(string tableName, Dictionary<string, AttributeValue> key, CancellationToken cancellationToken = default)
        {
            return GetItemAsync(new GetItemRequest { TableName = tableName, Key = key }, cancellationToken);
        }

        public Task<GetItemResponse> GetItemAsync(string tableName, Dictionary<string, AttributeValue> key, bool consistentRead, CancellationToken cancellationToken = default)
        {
            return GetItemAsync(new GetItemRequest { TableName = tableName, Key = key, ConsistentRead = consistentRead }, cancellationToken);
        }

        public Task<PutItemResponse> PutItemAsync(string tableName, Dictionary<string, AttributeValue> item, CancellationToken cancellationToken = default)
        {
            return PutItemAsync(new PutItemRequest { TableName = tableName, Item = item }, cancellationToken);
        }

        public Task<PutItemResponse> PutItemAsync(string tableName, Dictionary<string, AttributeValue> item, ReturnValue returnValues, CancellationToken cancellationToken = default)
        {
            return PutItemAsync(new PutItemRequest { TableName = tableName, Item = item, ReturnValues = returnValues }, cancellationToken);
        }

        public Task<ScanResponse> ScanAsync(string tableName, List<string> attributesToGet, CancellationToken cancellationToken = default)
        {
            return ScanAsync(new ScanRequest { TableName = tableName, AttributesToGet = attributesToGet }, cancellationToken);
        }

        public Task<ScanResponse> ScanAsync(string tableName, Dictionary<string, Condition> scanFilter, CancellationToken cancellationToken = default)
        {
            return ScanAsync(new ScanRequest { TableName = tableName, ScanFilter = scanFilter }, cancellationToken);
        }

        public Task<ScanResponse> ScanAsync(string tableName, List<string> attributesToGet, Dictionary<string, Condition> scanFilter, CancellationToken cancellationToken = default)
        {
            return ScanAsync(new ScanRequest { TableName = tableName, AttributesToGet = attributesToGet, ScanFilter = scanFilter }, cancellationToken);
        }

        public Task<UpdateItemResponse> UpdateItemAsync(string tableName, Dictionary<string, AttributeValue> key, Dictionary<string, AttributeValueUpdate> attributeUpdates, CancellationToken cancellationToken = default)
        {
            return UpdateItemAsync(new UpdateItemRequest { TableName = tableName, Key = key, AttributeUpdates = attributeUpdates }, cancellationToken);
        }

        public Task<UpdateItemResponse> UpdateItemAsync(string tableName, Dictionary<string, AttributeValue> key, Dictionary<string, AttributeValueUpdate> attributeUpdates, ReturnValue returnValues, CancellationToken cancellationToken = default)
        {
            return UpdateItemAsync(new UpdateItemRequest { TableName = tableName, Key = key, AttributeUpdates = attributeUpdates, ReturnValues = returnValues }, cancellationToken);
        }

        public Task<CreateBackupResponse> CreateBackupAsync(CreateBackupRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.CreateBackupAsync(request, cancellationToken);
        }

        public Task<CreateGlobalTableResponse> CreateGlobalTableAsync(CreateGlobalTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.CreateGlobalTableAsync(request, cancellationToken);
        }

        public Task<CreateTableResponse> CreateTableAsync(string tableName, List<KeySchemaElement> keySchema, List<AttributeDefinition> attributeDefinitions, ProvisionedThroughput provisionedThroughput, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.CreateTableAsync(tableName, keySchema, attributeDefinitions, provisionedThroughput, cancellationToken);
        }

        public Task<CreateTableResponse> CreateTableAsync(CreateTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.CreateTableAsync(request, cancellationToken);
        }

        public Task<DeleteBackupResponse> DeleteBackupAsync(DeleteBackupRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DeleteBackupAsync(request, cancellationToken);
        }

        public Task<DeleteTableResponse> DeleteTableAsync(string tableName, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DeleteTableAsync(tableName, cancellationToken);
        }

        public Task<DeleteTableResponse> DeleteTableAsync(DeleteTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DeleteTableAsync(request, cancellationToken);
        }

        public Task<DescribeBackupResponse> DescribeBackupAsync(DescribeBackupRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeBackupAsync(request, cancellationToken);
        }

        public Task<DescribeContinuousBackupsResponse> DescribeContinuousBackupsAsync(DescribeContinuousBackupsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeContinuousBackupsAsync(request, cancellationToken);
        }

        public Task<DescribeContributorInsightsResponse> DescribeContributorInsightsAsync(DescribeContributorInsightsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeContributorInsightsAsync(request, cancellationToken);
        }

        public Task<DescribeEndpointsResponse> DescribeEndpointsAsync(DescribeEndpointsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeEndpointsAsync(request, cancellationToken);
        }

        public Task<DescribeExportResponse> DescribeExportAsync(DescribeExportRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeExportAsync(request, cancellationToken);
        }

        public Task<DescribeGlobalTableResponse> DescribeGlobalTableAsync(DescribeGlobalTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeGlobalTableAsync(request, cancellationToken);
        }

        public Task<DescribeGlobalTableSettingsResponse> DescribeGlobalTableSettingsAsync(DescribeGlobalTableSettingsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeGlobalTableSettingsAsync(request, cancellationToken);
        }

        public Task<DescribeKinesisStreamingDestinationResponse> DescribeKinesisStreamingDestinationAsync(DescribeKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeKinesisStreamingDestinationAsync(request, cancellationToken);
        }

        public Task<DescribeLimitsResponse> DescribeLimitsAsync(DescribeLimitsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeLimitsAsync(request, cancellationToken);
        }

        public Task<DescribeTableResponse> DescribeTableAsync(string tableName, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeTableAsync(tableName, cancellationToken);
        }

        public Task<DescribeTableResponse> DescribeTableAsync(DescribeTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeTableAsync(request, cancellationToken);
        }

        public Task<DescribeTableReplicaAutoScalingResponse> DescribeTableReplicaAutoScalingAsync(DescribeTableReplicaAutoScalingRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeTableReplicaAutoScalingAsync(request, cancellationToken);
        }

        public Task<DescribeTimeToLiveResponse> DescribeTimeToLiveAsync(string tableName, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeTimeToLiveAsync(tableName, cancellationToken);
        }

        public Task<DescribeTimeToLiveResponse> DescribeTimeToLiveAsync(DescribeTimeToLiveRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeTimeToLiveAsync(request, cancellationToken);
        }

        public Task<DisableKinesisStreamingDestinationResponse> DisableKinesisStreamingDestinationAsync(DisableKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DisableKinesisStreamingDestinationAsync(request, cancellationToken);
        }

        public Task<EnableKinesisStreamingDestinationResponse> EnableKinesisStreamingDestinationAsync(EnableKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.EnableKinesisStreamingDestinationAsync(request, cancellationToken);
        }

        public Task<ExportTableToPointInTimeResponse> ExportTableToPointInTimeAsync(ExportTableToPointInTimeRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ExportTableToPointInTimeAsync(request, cancellationToken);
        }

        public Task<ListBackupsResponse> ListBackupsAsync(ListBackupsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListBackupsAsync(request, cancellationToken);
        }

        public Task<ListContributorInsightsResponse> ListContributorInsightsAsync(ListContributorInsightsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListContributorInsightsAsync(request, cancellationToken);
        }

        public Task<ListExportsResponse> ListExportsAsync(ListExportsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListExportsAsync(request, cancellationToken);
        }

        public Task<ListGlobalTablesResponse> ListGlobalTablesAsync(ListGlobalTablesRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListGlobalTablesAsync(request, cancellationToken);
        }

        public Task<ListTablesResponse> ListTablesAsync(CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListTablesAsync(cancellationToken);
        }

        public Task<ListTablesResponse> ListTablesAsync(string exclusiveStartTableName, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListTablesAsync(exclusiveStartTableName, cancellationToken);
        }

        public Task<ListTablesResponse> ListTablesAsync(string exclusiveStartTableName, int limit, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListTablesAsync(exclusiveStartTableName, limit, cancellationToken);
        }

        public Task<ListTablesResponse> ListTablesAsync(int limit, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListTablesAsync(limit, cancellationToken);
        }

        public Task<ListTablesResponse> ListTablesAsync(ListTablesRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListTablesAsync(request, cancellationToken);
        }

        public Task<ListTagsOfResourceResponse> ListTagsOfResourceAsync(ListTagsOfResourceRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListTagsOfResourceAsync(request, cancellationToken);
        }

        public Task<RestoreTableFromBackupResponse> RestoreTableFromBackupAsync(RestoreTableFromBackupRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.RestoreTableFromBackupAsync(request, cancellationToken);
        }

        public Task<RestoreTableToPointInTimeResponse> RestoreTableToPointInTimeAsync(RestoreTableToPointInTimeRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.RestoreTableToPointInTimeAsync(request, cancellationToken);
        }

        public Task<TagResourceResponse> TagResourceAsync(TagResourceRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.TagResourceAsync(request, cancellationToken);
        }

        public Task<UntagResourceResponse> UntagResourceAsync(UntagResourceRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UntagResourceAsync(request, cancellationToken);
        }

        public Task<UpdateContinuousBackupsResponse> UpdateContinuousBackupsAsync(UpdateContinuousBackupsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateContinuousBackupsAsync(request, cancellationToken);
        }

        public Task<UpdateContributorInsightsResponse> UpdateContributorInsightsAsync(UpdateContributorInsightsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateContributorInsightsAsync(request, cancellationToken);
        }

        public Task<UpdateGlobalTableResponse> UpdateGlobalTableAsync(UpdateGlobalTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateGlobalTableAsync(request, cancellationToken);
        }

        public Task<UpdateGlobalTableSettingsResponse> UpdateGlobalTableSettingsAsync(UpdateGlobalTableSettingsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateGlobalTableSettingsAsync(request, cancellationToken);
        }

        public Task<UpdateTableResponse> UpdateTableAsync(string tableName, ProvisionedThroughput provisionedThroughput, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateTableAsync(tableName, provisionedThroughput, cancellationToken);
        }

        public Task<UpdateTableResponse> UpdateTableAsync(UpdateTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateTableAsync(request, cancellationToken);
        }

        public Task<UpdateTableReplicaAutoScalingResponse> UpdateTableReplicaAutoScalingAsync(UpdateTableReplicaAutoScalingRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateTableReplicaAutoScalingAsync(request, cancellationToken);
        }

        public Task<UpdateTimeToLiveResponse> UpdateTimeToLiveAsync(UpdateTimeToLiveRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateTimeToLiveAsync(request, cancellationToken);
        }

        public Task<DescribeImportResponse> DescribeImportAsync(DescribeImportRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DescribeImportAsync(request, cancellationToken);
        }

        public Task<ImportTableResponse> ImportTableAsync(ImportTableRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ImportTableAsync(request, cancellationToken);
        }

        public Task<ListImportsResponse> ListImportsAsync(ListImportsRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.ListImportsAsync(request, cancellationToken);
        }

        public Amazon.Runtime.Endpoints.Endpoint DetermineServiceOperationEndpoint(AmazonWebServiceRequest request)
        {
            return amazonDynamoDB.DetermineServiceOperationEndpoint(request);
        }

        public void Dispose()
        {
        }

        private static void ValidateRequest(AmazonDynamoDBRequest request)
        {
            switch (request)
            {
                case GetItemRequest getItemRequest:
                    ValidateRequest(getItemRequest);
                    return;
                case PutItemRequest putItemRequest:
                    ValidateRequest(putItemRequest);
                    return;
                case UpdateItemRequest updateItemRequest:
                    ValidateRequest(updateItemRequest);
                    return;
                case DeleteItemRequest deleteItemRequest:
                    ValidateRequest(deleteItemRequest);
                    return;
                case TransactWriteItemsRequest transactWriteItemsRequest:
                    ValidateRequest(transactWriteItemsRequest);
                    return;
                case TransactGetItemsRequest transactGetItemsRequest:
                    ValidateRequest(transactGetItemsRequest);
                    return;
                default:
                    throw new NotSupportedException();
            }
        }

        private static void ValidateRequest(GetItemRequest request)
        {
            if (request.AttributesToGet?.Count > 0)
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Key?.Count == 0)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }

            if (request.Key?.Where(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))).Any() ?? false)
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (!string.IsNullOrWhiteSpace(request.ProjectionExpression) && ItemAttributeName.Values.Any(v => request.ProjectionExpression.Contains(v.Value, StringComparison.Ordinal)))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (request.ExpressionAttributeNames != null && request.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }
        }

        private static void ValidateRequest(PutItemRequest request)
        {
            if (request.ConditionalOperator != null || (request.Expected?.Count > 0))
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (request.ReturnValues != null && request.ReturnValues != ReturnValue.NONE && request.ReturnValues != ReturnValue.ALL_OLD)
            {
                throw new NotSupportedException($"ReturnValues {request.ReturnValues} is not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Item.Any(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (!string.IsNullOrWhiteSpace(request.ConditionExpression) && ItemAttributeName.Values.Any(v => request.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (request.ExpressionAttributeNames != null && request.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }
        }

        private static void ValidateRequest(UpdateItemRequest request)
        {
            if (request.ConditionalOperator != null || (request.Expected?.Count > 0) || (request.AttributeUpdates?.Count > 0))
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (request.ReturnValues == ReturnValue.UPDATED_OLD || request.ReturnValues == ReturnValue.UPDATED_NEW)
            {
                throw new NotSupportedException($"ReturnValues {request.ReturnValues} is not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Key?.Count == 0)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }

            if (request.Key?.Where(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))).Any() ?? false)
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (!string.IsNullOrWhiteSpace(request.ConditionExpression) && ItemAttributeName.Values.Any(v => request.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (!string.IsNullOrWhiteSpace(request.UpdateExpression) && ItemAttributeName.Values.Any(v => request.UpdateExpression.Contains(v.Value, StringComparison.Ordinal)))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (request.ExpressionAttributeNames != null && request.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }
        }

        private static void ValidateRequest(DeleteItemRequest request)
        {
            if (request.ConditionalOperator != null || (request.Expected?.Count > 0))
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Key?.Count == 0)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }

            if (request.Key?.Where(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))).Any() ?? false)
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (!string.IsNullOrWhiteSpace(request.ConditionExpression) && ItemAttributeName.Values.Any(v => request.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }

            if (request.ExpressionAttributeNames != null && request.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }
        }

        private static void ValidateRequest(TransactGetItemsRequest request)
        {
            if (request.TransactItems != null && request.TransactItems.Any(v => string.IsNullOrWhiteSpace(v.Get.TableName)))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.TransactItems != null && request.TransactItems.Any(v => v.Get.Key?.Count == 0))
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }

            if (request.TransactItems != null && request.TransactItems.Any(HasReservedAttribute))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }
        }

        private static void ValidateRequest(TransactWriteItemsRequest request)
        {
            if (request.TransactItems != null && request.TransactItems.Any(v => string.IsNullOrWhiteSpace(v.ConditionCheck?.TableName ?? v.Delete?.TableName ?? v.Put?.TableName ?? v.Update?.TableName)))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.TransactItems != null && request.TransactItems.Any(IsKeyNull))
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }

            if (request.TransactItems != null && request.TransactItems.Any(HasReservedAttribute))
            {
                throw new InvalidOperationException("Request must not contain a reserved attribute");
            }
        }

        private static bool IsKeyNull(TransactWriteItem value)
        {
            if (value.ConditionCheck != null)
            {
                return value.ConditionCheck.Key?.Count == 0;
            }

            if (value.Delete != null)
            {
                return value.Delete.Key?.Count == 0;
            }

            if (value.Put != null)
            {
                return false;
            }

            if (value.Update != null)
            {
                return value.Update.Key?.Count == 0;
            }

            throw new NotSupportedException();
        }

        private static bool HasReservedAttribute(TransactGetItem value)
        {
            if (value.Get?.Key.Any(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))) ?? false)
            {
                return true;
            }

            if (!string.IsNullOrWhiteSpace(value.Get?.ProjectionExpression) && ItemAttributeName.Values.Any(v => value.Get.ProjectionExpression.Contains(v.Value, StringComparison.Ordinal)))
            {
                return true;
            }

            if (value.Get?.ExpressionAttributeNames != null && value.Get.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
            {
                return true;
            }

            return false;
        }

        private static bool HasReservedAttribute(TransactWriteItem value)
        {
            if (value.ConditionCheck != null)
            {
                if (value.ConditionCheck.Key?.Where(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))).Any() ?? false)
                {
                    return true;
                }

                if (!string.IsNullOrWhiteSpace(value.ConditionCheck.ConditionExpression) && ItemAttributeName.Values.Any(v => value.ConditionCheck.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
                {
                    return true;
                }

                if (value.ConditionCheck.ExpressionAttributeNames != null && value.ConditionCheck.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
                {
                    return true;
                }

                return false;
            }

            if (value.Delete != null)
            {
                if (value.Delete.Key?.Where(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))).Any() ?? false)
                {
                    return true;
                }

                if (!string.IsNullOrWhiteSpace(value.Delete.ConditionExpression) && ItemAttributeName.Values.Any(v => value.Delete.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
                {
                    return true;
                }

                if (value.Delete.ExpressionAttributeNames != null && value.Delete.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
                {
                    return true;
                }

                return false;
            }

            if (value.Put != null)
            {
                if (value.Put.Item.Any(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))))
                {
                    return true;
                }

                if (!string.IsNullOrWhiteSpace(value.Put.ConditionExpression) && ItemAttributeName.Values.Any(v => value.Put.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
                {
                    return true;
                }

                if (value.Put.ExpressionAttributeNames != null && value.Put.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
                {
                    return true;
                }

                return false;
            }

            if (value.Update != null)
            {
                if (value.Update.Key?.Where(k => ItemAttributeName.Values.Contains(new ItemAttributeName(k.Key))).Any() ?? false)
                {
                    return true;
                }

                if (!string.IsNullOrWhiteSpace(value.Update.ConditionExpression) && ItemAttributeName.Values.Any(v => value.Update.ConditionExpression.Contains(v.Value, StringComparison.Ordinal)))
                {
                    return true;
                }

                if (!string.IsNullOrWhiteSpace(value.Update.UpdateExpression) && ItemAttributeName.Values.Any(v => value.Update.UpdateExpression.Contains(v.Value, StringComparison.Ordinal)))
                {
                    return true;
                }

                if (value.Update.ExpressionAttributeNames != null && value.Update.ExpressionAttributeNames.Values.Any(v => ItemAttributeName.Values.Contains(new ItemAttributeName(v))))
                {
                    return true;
                }

                return false;
            }

            throw new NotSupportedException();
        }

        private async Task<ImmutableList<ItemRecord>> GetItemImagesAsync(Transaction transaction, CancellationToken cancellationToken)
        {
            // Get the first saved image for each item in the transaction
            var itemImageGroups = await Task.WhenAll(transaction
                .Requests
                .Select(request => itemImageStore.GetItemImagesAsync(new TransactionVersion(transaction.Id, request.Id), cancellationToken))).ConfigureAwait(false);

            return [.. itemImageGroups
                .SelectMany(v => v)
                .GroupBy(v => v.Key)
                .Select(v => v.First())];
        }

        public Task<DeleteResourcePolicyResponse> DeleteResourcePolicyAsync(DeleteResourcePolicyRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.DeleteResourcePolicyAsync(request, cancellationToken);
        }

        public Task<GetResourcePolicyResponse> GetResourcePolicyAsync(GetResourcePolicyRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.GetResourcePolicyAsync(request, cancellationToken);
        }

        public Task<PutResourcePolicyResponse> PutResourcePolicyAsync(PutResourcePolicyRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.PutResourcePolicyAsync(request, cancellationToken);
        }

        public Task<UpdateKinesisStreamingDestinationResponse> UpdateKinesisStreamingDestinationAsync(UpdateKinesisStreamingDestinationRequest request, CancellationToken cancellationToken = default)
        {
            return amazonDynamoDB.UpdateKinesisStreamingDestinationAsync(request, cancellationToken);
        }
    }
}
