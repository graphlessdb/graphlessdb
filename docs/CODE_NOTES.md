# Notes on the code

The code has no comments, as guardrails rule GR0012 asks. This says what it cannot: why it is as it is, which proofs cover it, and what DynamoDB requires.

Notes are listed by file, and then by the type or member they are about. When you change one of those, check its notes here too.

## Open questions

- `Domain.Graph.Services/RDFTripleFactory.cs`, `HasProp`: The indexed value cannot be an empty string, we must replace it. Is this appropriate ???
- `Domain.Graph.Services/RDFTripleFactory.cs`, `HasInEdgeProp`: The indexed value cannot be an empty string, we must replace it. Is this appropriate ???
- `Domain.Graph.Services/RDFTripleFactory.cs`, `HasOutEdgeProp`: The indexed value cannot be an empty string, we must replace it. Is this appropriate ???
- `Domain.Graph.Services/RDFTripleGraphQueryService.cs`, `TryGetVersionedNodesAsync`: Check
- `Domain.Graph/EdgesNotFoundException.cs`: This needs to be renamed, it's used in a case where database may by updated between composite queries
- `Query.Services/GraphExecutionContextExtensions.cs`, `TryFindResult`: Change to BFS to maintain balanced results
- `Query.Services/GraphNodeFilterService.cs`, `GetNodeByIdCursor`: Check partition logic here
- `Query/FluentEdgeConnectionQuery.cs`, `InAndOutFromEdges`: NodeConnectionOptions contains ordering which is not possible
- `GraphDBExtensions.cs`, `MutateAsync`: Perhaps add a way to ensure only one Put operation can be used

## GraphlessDB.Analyzers

### Analyzers/GraphSchemaExtensions.cs

- `ThrowIfInvalid`: Every node can be ordered and filtered by it, see INodeOrder and INodeFilter

### Collections.Immutable/ImmutableDictionarySequence.cs

- `GetHashCode`: Equal dictionaries can have their items in a different order

## GraphlessDB.Core

### Collections.Immutable/ImmutableDictionarySequence.cs

- `GetHashCode`: Equal dictionaries can have their items in a different order

### Collections/ImmutableStructuralEqualityComparer.cs

- `GetHashCode`: Equal dictionaries can have their entries in a different order

### Collections/ImmutableTreeExtensions.cs

- `IsAtOrBelow`: Is the key that of the ancestor, or of a node somewhere below it?
- `WithKeys`: Gives the nodes other keys, which must all be different. The order of children is kept.

### Text/Utf8Text.cs

- Text as DynamoDB sees it, which is UTF-8 and sorted by its bytes.
- `Comparer`: Sorts as the UTF-8 bytes would. The usual ordinal comparison does not, for characters from U+10000, which .NET writes as two units that are less than U+E000. src/Verification/KeyText.dfy proves that this puts them right.
- `ToWellFormed`: The text with any half of a character replaced by U+FFFD, as happens when it is sent to DynamoDB.
- `Truncate`: The first part of the text, up to a length, without splitting a character.

## GraphlessDB.Domain

### Domain.Graph.Services/GraphSerializationService.cs

- `GetPropertyAsString`: Text that is the same whatever language the computer uses, and that sorts as the values do. Those that are only names, such as enums, sort by name. Changing how a value is written changes the keys of the rows that are stored.
- `GetPropertyAsString`: Those at the same instant are equal, wherever they are

### Domain.Graph.Services/RDFTripleFactory.cs

- `GetKeyText`: As much of a value as is in the predicate, which limits how much is looked for there.
- `GetHasPropRDFTriples`: Currently if DeletedAt and Version were stored, the values would remain after deletion because the deleted object values for these does not match the data in the database and thus the update (delete) does not work correctly.  It makes sense that they are not stored anyway.

### Domain.Graph.Services/RDFTripleGraphQueryService.cs

- `ClearPartitionAsync`: With the # so as not to find those of a graph with a name that begins with this one's
- `GetConnectionByTypeAsync`: The index can be out of date. If that matters, the nodes are read from the table.
- `GetNodesOfRowsAsync`: The node that each row of the index is for, or null if the node no longer has the row. The index can be out of date, and have the row for a property's old value, its new value, or both. IndexedReads.tla shows what can happen.
- `GetNodesOfRowsAsync`: Either could be the one that is out of date. A node is read again for all of its rows, or it could be found twice.
- `GetNodesOfRowsAsync`: An earlier version of the library could store a value differently, and then the row is still in the table
- `GetNodesOfRowsAsync`: The node may have changed before the row was read. If it is still the same, it has the row.
- `ToConnectionResponse`: Nodes that are null are left out, but the next page still follows the last row
- `ReadPartitionsAsync`: Every partition is read for every filter
- `ReadPartitionsAsync`: The predicate of a node's row ends with its id
- `GetValueFilter`: Only the beginning of a long value is in the predicate, and a value can contain the # that is after it
- `GetEdgeConnectionAsync`: The edges of each node in turn. Those of one node are in order of the property, if any, and then of their ids. The key of an edge is the same in both directions, so one from a node to itself is found once.
- `GetEdgeConnectionAsync`: The cursor is an edge of one of the nodes. The nodes before that one have been read.
- `GetEdgeConnectionAsync`: The rows are in the order of the nodes, so each belongs to the one that its position says
- `GetEdgeCursorKey`: The node whose edge it is, and what comes after the prefix in the edge's predicate
- `PutAsync`: Every node that is put, checked, or at either end of an edge that is put
- `PutAsync`: Those that need nothing to be read are first, so if several cannot be written, the error is for one of them
- `GetNodeWritesAsync`: What to write for a node, as decided by src/Verification/GraphDecision.dfy. Graph.dfy proves that the graph then stays consistent, however many puts there are at once.
- `GetNodeWritesAsync`: The rows are read after the version is known, or by the caller having read the version being replaced
- `ReadBeforeDeleteAsync`: Its version, and then whether it has edges other than those being put
- `HasOtherEdgeAsync`: One more than those being put is enough
- `GetEdgeWritesAsync`: An edge's row has a stamp, which is different each time that it is written. The property rows are only right to change if they were read after a stamp that is still there when the change is made.
- `GetRowChanges`: The changes that make the stored rows into those that are wanted
- `GetEdgePropRdfTriplesAsync`: The rows for an edge's properties are among those for all of a node's edges of that type, which can be many. Both of its nodes have the same rows for it, so this only reads all of those for the node which has fewer.
- `GetEdgePropRdfTriplesAsync`: The rows not yet read, which the other node must have
- `ToPageInfo`: The cursors of the rows that were read, even if a node has since been deleted
- `ToCursorNode`: The row is all that is needed to continue. The positions of each query, which used to be here too, are not.

### Domain.Graph.Services/RowPages.cs

- Makes one page from the results of several queries, such as one for each partition. A row's key is its predicate after what is the same for every row of a query, and a cursor gives the key of the last row of a page. So any cursor can be read from in either direction, and stays valid if its row is deleted. src/Verification/GraphPages.dfy proves that each row is read once and in order.
- `ReadAsync`: There may be more, but not that match, so read until there is one too many or none are left
- `Merge`: The first rows in order of their keys, leaving out those that were found by more than one query.

### Domain.Graph.Services/RowQuery.cs

- A query for the rows with a predicate that begins with Prefix and then KeyPrefix. `Prefix`: What comes before the key. `KeyPrefix`: How the wanted keys begin. `IsMatch`: Whether a row is wanted, given its value, if its predicate does not say. `ReadAsync`: Reads some rows, given the beginning of the predicate and the predicate to start after.

### Domain.Graph.Services/SortableNumber.cs

- Writes numbers as text that sorts in the same order: a sign, one character for the power of ten, and then the digits, which are inverted if the number is negative. src/Verification/Numbers.dfy proves that the order is right.
- `EndOfNegativeFraction`: Sorts after every inverted character, as -1.5 is less than -1
- `Encode`: Encodes a number, given as text in the invariant culture.
- `Decode`: The number that was encoded, as text in the invariant culture.
- `LayOut`: The layout depends only on the kind and the exponent, so that the digits line up. It is how .NET writes most numbers, but without the exponent, which would sort after a point.

### Domain.Graph/ConnectionExtensions.cs

- `FromCursorInclusive`: The item with the cursor and those after it. This and the three like it are for a page that is in order, as read with `ConnectionArguments.First`. What they leave out is on the previous or next page.
- `FromCursorExclusive`: Those after the item with the cursor.
- `ToCursorInclusive`: The item with the cursor and those before it.
- `ToCursorExclusive`: Those before the item with the cursor.
- `ToPart`: Some of the edges, where any that were left out are on the next page or else the previous one
- `Truncate`: What is left out is on the next page, in the direction being read
- `GetPagedConnection`: Those after the item with the cursor that the page starts after, or all of them if it has none. This does not limit how many there are, which `Truncate` does.
- `GetPagedConnection`: Cursors are not in order, as they are encoded, so it is found by its place

### Domain.Graph/CursorNode.cs

- `CreateEndOfData`: If EndOfData is set it signifies that this is the last node. DISCUSSION If its unique then "FromCursorExclusive" when rehydrated doesn't work. Setting back to static single value to see if there are any issues with that.

### Domain.Graph/EdgeKey.cs

- `CompareTo`: As everything in .NET sorts after null

### Domain.Graph/GlobalId.cs

- `Parse`: The type's name cannot contain a #, but the id can

### Domain.Graph/HadInEdge.cs

- `ToText`: To the tick, as an edge can be deleted, created and deleted again within a second

### Domain.Graph/HadOutEdge.cs

- `ToText`: To the tick, as an edge can be deleted, created and deleted again within a second

### Domain.Graph/HasProp.cs

- `HasProp`: Subject is required for sorting when query results have the same propertyValue
- `Parse`: The value is the only part that can contain a #
- `PropertiesByTypePropertyNameAndValue`: Finds the values that begin with this one

### Domain.Graph/HasType.cs

- `HasType`: Subject is required for explicit ordering of type records

### Domain.Graph/HasTypeCursor.cs

- The cursor has
  - a primary subject+partition which defines the ultimate position, this can be used to fetch a node again
  - addition subject+partition info, this can be used as the exclusive start key to carry on querying within each partition

### Domain.Graph/MutationId.cs

- `Next`: DynamoDB can only take idempotency keys up to 36 chars. Two that differ only after that must not be the same, or the second write would be ignored.

### Domain.Graph/VersionedNodeKey.cs

- `Id`: public string TypeName { get; }

## GraphlessDB.Query

### Query.Services/GraphEdgeFilterService.cs

- `TryGetEdgePushdownQueryData`: The store has no rows for it, so no edges would be found
- `TryGetFilterArguments`: If an order is specified then we must either
  - have no filter pushed down the to db
  - have a filter which also matches the order arg which can be shared and pushed down to the db
  - CANNOT have a order A and a filter B
- `TryGetFilterArguments`: No match so we cant use any of the filters to push down to db
- `TryGetFilterArguments`: Check if this propert is indexed in the db, if not then we cant push this down to the db level
- `TryGetFilterArguments`: Not used to query, only to filter what is read

### Query.Services/GraphNodeFilterService.cs

- `TryGetDataLayerNodeOrder`: If there is no order then use a filter if available
- `TryGetDataLayerNodeFilter`: Return a matching filter if there is one and if the operator and value are supported at the database level
- `IsEdgeFilterMatchAsync`: The filter does not say which of the node's edges it means
- `AreAllMatchesAsync`: Is there a node at the other end of the edges, and do all of them match?
- `AreAllMatchesAsync`: A node may be missing, as when following the edges

### Query.Services/GraphQueryExecutionService.cs

- `GetResultAsync`: The page is that of the outermost query that has one. If that is not the first query then it is for the nodes of its edges.
- `MutateAsync`: Increased this value to account for dynamo stream events where only parts of the data have been updated

### Query.Services/QueryBatch.cs

- The next items of a query, in order. There can be none even if there are more to come. `Items`: The items. `IsMoreKnown`: There is certain to be another item after these.

### Query.Services/QuerySources.cs

- Reads the items of any part of a query, a batch at a time and only as far as they are asked for.
  Each kind of query is a list of items that is made from the lists of its children. src/Verification/Queries.dfy says which list, and proves that reading it in pages, from cursors and in batches of any size gives the same items.
  The cursor of an item is all that is needed to go on from it:
  - nodes: the row of the node
  - edges of nodes: the row of the edge, and below it the cursor of the node
  - nodes of edges: the cursor of the edge. If both ends are wanted, which of them it is, and below that the edge's cursor
  - where: a marker, and below it the cursor of the item
  - first, single, and the node of a single edge: the cursor of the item that it comes from
  - zip: which side the item is from, and below it the last item read from each side
- `IsChildForward`: Only a page is read backward, so "first" is the last item only if there is no other connection above it
- `ReadOneAsync`: There is nothing after a single item
- `ReadNodeConnectionAsync`: It may have been deleted since
- `ReadEdgesOfNodesAsync`: It may have been deleted since
- `ReadEdgesOfNodesAsync`: The first node is the one that the cursor's edge is from, unless it has been deleted
- `GetEdgeReader`: The type of the nodes that the edges are from, and how to read their keys
- `ReadEdgesAsync`: An edge may have been deleted since its key was read, so it is left out
- `ReadNodesOfEdgesAsync`: Cursors without an index are from before there was one, when both ends of the edge had been read
- `GetStart`: A side that nothing was read from is marked, or left out if it is the last
- `GetEdgeOfCursor`: The node whose edge it is, and the edge
- `ZipReader`: One side of a zip: the items that have been read but not taken, and the cursor of the last one taken

### Query.Services/QueryStart.cs

- Where to start reading a query. `Cursor`: An item that the query returned before, or null to start with the first. `IsAt`: Start with that item itself, to go on with what comes from it. Otherwise start after it.

### Query.Services/ValueFilterItemExtensions.cs

- `IsMatch`: Does the node's or edge's property match? No filter matches a property that has no value.

### Query/DateTimeFilterExtensions.cs

- `IsMatch`: public string? Lt { get; set; }
- `IsMatch`: public string? Ge { get; set; }
- `IsMatch`: public string? Gt { get; set; }

### Query/FluentNodeConnectionQuery.cs

- `Zip`: The two can have parts in common, but a part belongs to only one place in a query

### Query/GraphQueryItemExtensions.cs

- `IsConnection`: Can the query give more than one item?

### Query/NodeConnectionResult.cs

- Dependant connection position
- Prefiltered connection position
- More data is required from the dependant connection
- More data is available to process within the local prefiltered connection

### ServiceCollectionExtensions.cs


## GraphlessDB.Storage.DynamoDB

### DynamoDB.Transactions.Internal/AmazonDynamoDBOptions.cs

- `DefaultTransactGetItemCountMaxValue`: https://aws.amazon.com/about-aws/whats-new/2022/09/amazon-dynamodb-supports-100-actions-per-transaction/

### DynamoDB.Transactions.Internal/AmazonDynamoDBWithTransactions.cs

- `CompleteTransactionAsync`: Once the outcome is decided it cannot change, so being unable to clean up is not a failure. Whoever next needs the items does it, or housekeeping. Transactions.tla shows why callers have to be told the outcome instead.
- `TryRunHouseKeepingAsync`: Its age is checked when it is removed, after reading it again
- `FinishTransactionAsync`: Rolls the transaction back, unless it has been decided that it commits, in which case the commit is finished
- `FinishTransactionAsync`: Transaction is already completed, ignore
- `FinishTransactionAsync`: Tidying up failed. Doing it again here, rather than hiding it, reports why if it still fails.
- `FinishTransactionAsync`: Another process has tidied up
- `AcquireItemLocksAsync`: Re attempt after lock release
- `ProcessTransactionConflictAsync`: Attempt to rollback / commit the entire other transaction
- `ProcessTransactionConflictAsync`: Don't process an recently updated transaction as it would be half way through
- `ProcessTransactionConflictAsync`: Other transaction was already completed, carry on...
- `ProcessTransactionConflictAsync`: No transaction to rollback, release lock on individual item and carry on...
- `ProcessTransactionConflictAsync`: Another process has released it, or is about to. The reasons are not about the caller's conditions, and trying to lock the items again tells whether they are free.
- `ValidateAppendRequestAsync`: DynamoDB does not allow a request to have two operations on one item. It has to be refused before it is added to the transaction, which could otherwise be neither committed nor rolled back.
- `ProcessRequestAsync`: The reasons are not about the caller's items
- `ProcessRequestAsync`: The request has been applied before, so its items were backed up then
- `ProcessRequestAsync`: Check transaction after acquiring locks and backing up images in case another process has committed or rolled it back
- `ProcessRequestAsync`: Revert the changes we just made. If another process has committed them instead, they are for it to finish, because a lock may be all there is to say that an item is to be deleted.
- `ProcessRequestAsync`: Expected when whoever finished the transaction has already released its locks and deleted its images. The caller needs to know that the transaction finished, not that there was nothing to do.
- `ProcessRequestAsync`: The transaction may have a later version by now, as another process may have added a request
- `ProcessTransactionAsync`: Either another process has finished it, and it has since been removed, or it can be done later
- `ProcessTransactionAsync`: Not a later version, even if one was seen. The next write to the transaction must fail if another process has added a request, because that request may not have been applied.
- `TidyUpAsync`: Releases the locks of a transaction whose outcome is decided, and removes its backups
- `TransactWriteItemsAsync`: We can shortcut the batched transactions because this group of items fits within the standard dynamodb transaction limit
- `TransactWriteItemsAsync`: Re attempt after lock release
- `IsCommittedAfterFailureAsync`: Rolls the transaction back, unless it turns out that it committed, for example if the response was lost
- `InternalTransactWriteItemsAsync`: They were all asked for, to find out if any were locked
- `WithNoExistingTransactionCondition`: Failed items are always returned, because they show whether a lock was the cause
- `WithNotLocked`: The brackets matter, as otherwise an OR in the condition would allow a write to a locked item
- `GetItemImagesAsync`: Get the first saved image for each item in the transaction

### DynamoDB.Transactions.Internal/BusyItems.cs

- DynamoDB cancels a transactional request if another is writing to one of its items at that moment. The AWS SDK does not try again.
- `GetDelay`: Doubles each time, and differs between callers, so that they do not keep meeting.

### DynamoDB.Transactions.Internal/CommittedIsolatedGetItemService.cs

- Reads the value each item had, at the instant it was read, as of the last transaction to commit. Src/Verification proves that the decision this makes for each item is right, and Reads.dfy says what it depends on.
- `MaxAttempts`: Reading again is only needed when a transaction finishes during the read, so running out means that something is wrong, such as a lock left behind by a transaction which has been removed.
- `BatchGetItemAsync`: These are for the caller to request again, so must not include what was added to the request
- `BatchGetItemAsync`: DynamoDB returns the items in any order, and leaves out those that do not exist
- `TransactGetItemsAsync`: The items must all be as of the same instant, so if any has to be read again then they all do
- `ResolveAsync`: Finds the committed value of each item, which is empty if it does not exist, or null if it has to be read again. Transactions found to have committed are added to those given, for use the next time.
- `ItemRead`: An item as DynamoDB returned it
- `Holder`: A transaction holding a lock

### DynamoDB.Transactions.Internal/ItemProjection.cs

- The attributes to return from a read, as given by a projection expression.
- `ItemProjection`: DynamoDB rejects an expression which has the same attribute twice
- `RequestExpression`: The expression to send to DynamoDB, which also asks for the transaction attributes and the item's key.
- `RemoveAdded`: Removes what was added to the request from an item DynamoDB returned for it.
- `Apply`: Does what DynamoDB would do, for an item which did not come from it.
- `ToPath`: Converts a path such as Name.#other[2]

### DynamoDB.Transactions.Internal/LockOrder.cs

- The order in which a request too large for one DynamoDB transaction locks its items. If everyone uses the same order then whoever has the last item can always finish. Otherwise two requests can keep making each other fail, as Progress.tla shows.
- `GetAsync`: The position of each item in the request, in the order to lock them.
- `ToText`: Only has to differ between items, and to be the same for every process

### DynamoDB.Transactions.Internal/UnCommittedIsolatedGetItemService.cs

- `BatchGetItemAsync`: As DynamoDB does, leave out items that do not exist
- `BatchGetItemAsync`: These are for the caller to request again, so must not include what was added to the request
- `GetItem`: The item without its transaction attributes. A placeholder, saved to lock an item that does not exist, is left out.

### DynamoDB.Transactions.Storage/AttributeValueConverter.cs

- `Base64B`: Binary values used to be written to B and BS as if they were UTF-8 text, which failed unless they were. They are still read from there, as a transaction may have been started by an earlier version.

### DynamoDB.Transactions.Storage/CancellationReasonExtensions.cs

- DynamoDB gives a reason for each item of the request it was sent, which can be only part of what the caller asked for, and in another order. Callers go by position, so need one for each of their own.
- `InRequestOrder`: One for each item of the caller's request. `reasons`: Those that DynamoDB gave. `indexes`: Where each item that was sent is in the caller's request. `count`: How many items the caller's request has.
- `ReturnsFailedItem`: Whether the caller asked for the item to be returned if its condition fails.

### DynamoDB.Transactions.Storage/DefaultItemImageStore.cs

- `AddItemImagesAsync`: Whoever finishes a transaction deletes its images, and nothing looks for them after that. So none can be added once its outcome is decided.
- `AddItemImagesAsync`: Either the transaction is no longer active, which the caller checks next, or another process has already saved the images for this request, perhaps before stopping part way through. They were saved before any of its writes were applied, and the items have been locked since, so keep them.

### DynamoDB.Transactions.Storage/ITransactionStore.cs

- `ListAsync`: Gets up to the limit of the transactions which match, wherever they are in the table.
- `GetActiveCheck`: Gets a check that fails unless the transaction is still active. Including it in the write that takes an item lock stops an item being locked for a transaction which has already finished.

### DynamoDB.Transactions.Storage/ImmutableAttributeValue.cs

- An immutable class that can be used in map keys.  Does a copy of the attribute value to prevent any member from being mutated.
- `ToAttributeValue`: Any of these can be empty, except for sets

### DynamoDB.Transactions.Storage/LockedExpression.cs

- The caller's condition for an item, changed to be evaluated once the transaction has locked it. It holds only if the lock is still ours and the item has not been written, and it sees the item as it was before it was locked. The changes are made by src/Verification/ExpressionDecision.dfy, from which the C# is generated.
- `MissingName`: An attribute that no item has
- `Create`: If the item does not exist, the row that locks it still has its key, which the condition must not see
- `Create`: DynamoDB rejects names that are not used
- `AddApplied`: Marks the item as applied in the same write. The name is already defined by `Create`.
- `AlreadyApplied`: A condition that holds if the lock is still ours and the item has been written.
- `Copy`: Requests may be sent more than once, and sending a stream can move its position

### DynamoDB.Transactions.Storage/RequestService.cs

- `TryAdd`: What a transaction holds an item for once it makes another request of it, or null if it cannot. The decision is src/Verification/RequestDecision.dfy, from which the C# is generated.

### DynamoDB.Transactions.Storage/TransactionRecord.cs

- `Transaction`: Contains an image of the transaction item in DynamoDB, and methods to change that item. If any of those attempts to change the transaction fail, the item needs to be thrown away, re-fetched, and the change applied via the new item. Version - Gets the version of the transaction image currently loaded.  Useful for determining if the item has changed when committing the transaction.

### DynamoDB.Transactions.Storage/TransactionServiceExtensions.cs

- `TryRemoveAsync`: Deletes the transaction, only if it has not been update since the specified duration.  A transaction's "last updated date" is updated when:
  - A request is added to the transaction
  - The transaction switches to COMMITTED or ROLLED_BACK
  - The transaction is marked as completed.
  It returns whether the transaction was deleted, and throws if the transaction is not yet completed.
- `TryRemoveAsync`: expected, transaction already deleted
- `TryRemoveAsync`: Can only happen if the transaction isn't finalized or is already gone.

### DynamoDB.Transactions.Storage/VerifiedTransactions.cs

- Converts to and from the types in src/Verification/TransactionDecision.dfy.
- `ToRefusal`: Why a write that depends on the transaction was refused.

### DynamoDB.Transactions.Storage/VersionedItemStore.cs

- `AcquireLocksAsync`: Each write also checks that the transaction is active, so holds one fewer lock than the maximum
- `ThrowIfNotActiveAsync`: The check that the transaction is active follows the item locks in the request
- `GetRefusalAsync`: Why a write was refused, when it was not because of the caller's condition
- `GetFailedItemAsync`: The item that a failed condition was checked on, as the caller knows it, if it was asked for. If it was the lock that had gone, which every such condition also checks, then it says so instead.
- `GetConflictedItems`: The last is the check that the transaction is active, which has not failed
- `ReleaseLocksAsync`: Another process driving this transaction changed an item after we read it, so read it again
- `GetItemsToBackupAsync`: If the lock has gone then so has the need for a backup, and the item may hold another transaction's value
- `GetItemTransactionStatesAsync`: Fetch the Key attributes and the transaction attributes.  The key attributes are required to tell if a 'delete' operation has been fully committed
- `GetOldAttributes`: The item as it was before the transaction, which is backed up unless it did not exist
- `GetReadItemAsync`: Without the lock it could be the value of another transaction, which may never commit
- `IsMissing`: Whether the item does not exist as far as this transaction is concerned, although it has a row
- `ApplyRequestAsync`: There may not be any requests to actually process if they were deletes
- `ApplyRequestAsync`: As if the item had been deleted now
- `ApplyRequestAsync`: Otherwise it could return the item as it was before it was locked
- `ToApplyDelete`: Items are deleted when the lock is released, so until then there is only the condition to check
- `GetAppliedItem`: A put replaces the whole item, so has to include the lock
- `GetKeyPlaceholders`: Key attributes may have names that cannot be used in expressions, such as reserved words
- `ToReleaseLockTransactWriteItem`: The decision is GuardedRelease in src/Verification/LockDecision.dfy, from which its C# is generated. This only converts to and from it, which LockReleaseConformanceTests checks for every input. The state may be out of date, so every write is conditional on the transaction still holding the lock.
- `ToReleaseLockTransactWriteItem`: It is proved to have one

### DynamoDB.Transactions/TransactionCompletedException.cs

- The transaction has already been decided. The derived exceptions say which way.

### DynamoDB/AmazonDynamoDBClientExtensions.cs

- `DelayRetryAsync`: DynamoDB can leave part of a batch undone, for example if it is busy

### DynamoDB/TableSchemaService.cs

- `GetTableSchemaAsync`: Not the name in the response, which differs if the table was asked for by its ARN
- `Dispose`: This is being disposed before the above function finishes, so the lock is not

### Storage.Services.DynamoDB/AmazonDynamoDBRDFTripleIntegrityChecker.cs

- `CheckIntegrityAsync`: Probably should check matching in and out edges also
- `ClearAllDataAsync`: A scan that is not consistent can find nothing when there is something
- `GetNodeIntegrity`: They are the same in all of them
- `GetRdfTriplesAsync`: A lock on an item that does not exist

### Storage.Services.DynamoDB/AmazonDynamoDBRDFTripleItemService.cs

- `ToAttributeMap`: Which can be empty

### Storage.Services.DynamoDB/AmazonDynamoDBRDFTripleStore.cs

- `GetRDFTriplesAsync`: DynamoDB does not allow a key to be repeated
- `GetPageAsync`: Reads until the page is full, as DynamoDB returns fewer items if they are large, or if some of them are only locks on items that do not exist. It also says that there may be more items whenever the limit is reached, so this reads one more than was asked for to find out. StoreReads in StoreContract.dfy proves the result exact.
- `GetKeyCondition`: DynamoDB does not allow an empty prefix
- `ToDynamoDBRequest`: NOT ALLOWED ON GLOBAL SECONDARY INDEXES
- `ToTransactWriteItem`: One with no operation has already been refused

## GraphlessDB.Storage.FileBased

### Storage.Services.FileBased/FileBasedNodeEventProcessor.cs

- `ProcessAsync`: This one, and those after it, are tried again next time

### Storage.Services.FileBased/FileBasedRDFTripleStore.cs

- The in-memory store, read from a file for each request and written back to it. Only one store may use a directory at a time.
- `WriteRDFTriplesAsync`: Within the lock, so that events are in the order of the writes
- `Damaged`: Leaving out the line would delete the item for good on the next write
- `Save`: The file is replaced in one step, so that it has all of a write or none of it, even after a crash

### Storage.Services.FileBased/IFileBasedRDFEventReader.cs

- `Turns`: Gives each call that processes events its turn.
- `ReturnRDFTripleEvents`: Puts back events that were not processed, before any that have been added since.

## GraphlessDB.Storage.InMemory

### Storage.Services.InMemory/IInMemoryRDFEventReader.cs

- `Turns`: Gives each call that processes events its turn.
- `ReturnRDFTripleEvents`: Puts back events that were not processed, before any that have been added since.

### Storage.Services.InMemory/InMemoryNodeEventProcessor.cs

- `ProcessAsync`: This one, and those after it, are tried again next time

### Storage.Services.InMemory/InMemoryRDFTripleStore.cs

- Behaves as the DynamoDB store does, so that code which works with one works with the other. StoreContractTests checks each store, and StoreComparison compares them.
- `_tables`: The table after each of the latest writes, of which the last is the current one
- `QueryRDFTriplesByPartitionAndPredicateAsync`: DynamoDB cannot read this index consistently, whatever was asked for
- `WriteRDFTriplesAsync`: Within the lock, so that events are in the order of the writes

### Storage.Services.InMemory/InMemoryRDFTripleStoreOptions.cs

- `WritesBehind`: How out of date reads are, for testing code that will run on DynamoDB. Reads that are not consistent, and all queries by partition, do not see this number of the latest writes. DynamoDB usually catches up within a second, but here a read only does so after more writes. The default is 0, when every read sees every write.

### Storage.Services.InMemory/InMemoryRDFTripleStoreTable.cs

- The items in a store, which behave as they do in DynamoDB. A table is never modified, only replaced, so a write that fails part way through changes nothing. The decisions are src/Verification/StoreDecision.dfy, from which the C# is generated, and StoreContract.dfy proves what follows from them.
- `s_bySubject`: Sorted by byte value, as DynamoDB sorts strings
- `Items`: The items, in order of subject and then predicate.
- `Write`: The table after the write. Every item is decided on the table as it was before, as in DynamoDB.
- `GetPage`: The keys that match must be next to each other in the index, and none that match can be before the lower bound

## GraphlessDB.Storage

### Storage.Services/CachedRDFTripleStore.cs

- Remembers what has been read in a scope. A read is never older than one before it, or than a write in the scope that had finished, whether or not that write succeeded, which src/Verification/Cache.dfy proves. Queries by partition may be older, because DynamoDB cannot read their index consistently.
- `s_everything`: The state of a query of everything, which any write changes
- `_reads`: What has been read, each with a state that is replaced whenever what is known about it changes, and what it was read from: an item, a subject, or everything. Those that are not here have not been read since that was written.
- `_writes`: A state for each item and subject that has been written, and for everything
- `GetRDFTriplesAsync`: Don't attempt to check for cached items if it is a ConsistentRead
- `QueryRDFTriplesByPartitionAndPredicateAsync`: These use an index, which DynamoDB cannot read consistently, so they can miss the latest writes, even in this scope
- `WriteRDFTriplesAsync`: Even if it failed. It may have been made, or have failed because what is cached is out of date.
- `QueryAsync`: However a response was requested, it replaces the one before, so the key is the same
- `GetState`: Null if the scope has neither read nor written it. Otherwise it must be read consistently, because a read that is not consistent could return something older.
- `Remember`: If anything else finished since the read began, it is not known which is newer, so neither is remembered

### Storage.Services/OneAtATime.cs

- Runs actions one at a time, so that events are handled in order. Events.tla in src/Verification/tla shows why. If an action asks for another, that one is not run, because it could never begin. The first must do its work.

### Storage/RDFTripleKey.cs

- `CompareTo`: By the bytes of their UTF-8, as the stores sort them

### Storage/RDFTripleKeyWithPartition.cs

- `CompareTo`: By the bytes of their UTF-8, as the stores sort them

### Storage/WellFormedExtensions.cs

- Requests as DynamoDB sees them. It is sent UTF-8, which cannot have half a character, so each becomes U+FFFD. Every store starts with this, so that an item can be found by the key that it was written with.

### Storage/WriteRDFTriplesRequestExtensions.cs

- `CheckItemsAreDistinct`: Refuses a request with two operations on one item, as DynamoDB does. Every condition is on the items as they were before the request, so the operations could not be made in turn.

## utils

### faults/Adder.cs

- `Fault`: A fault. Names are the variables that it could leave without a value, if any.
- Adds the faults, and leaves out those that do not compile.
- `Build`: The real code is checked by its own build. This is a copy, with faults in it.
- `Swaps`: Swapped for each other, and those that are left out so that what they are called on is used instead
- `Faults`: Those with the same code can be written twice, but are the same fault
- `Write`: Read again, as the positions of what was made are not those in the text. The annotations are found by their ids.
- `FindCause`: The faults that an error is probably due to: the innermost around it, or else those that could leave its variable without a value.
- `Add`: The id of a new fault, or null if it did not compile
- `Add`: A literal says little without what it is in
- `IsFixed`: Text that is only for people to read, or that has to be a constant
- `IsCondition`: Those that are not bool do not compile, and are left out
- `VisitExpression`: It only matters where there is a synchronization context, such as a user interface
- `Force`: As though the condition were always false, or always true

### faults/Program.cs

- Shows whether the tests notice deliberate faults in the C#. `utils/run-faults.py` runs it, in three steps:
  - `add ROOT FILE...` puts faults that can be switched on into the files, which are in a copy of src, and builds it.
  - `reach TESTS.dll OUT NAMES` says which faults each test reaches.
  - `run TESTS.dll REACH OUT N..` switches on each fault in turn, and runs the tests that reach it until one fails.

### faults/Runner.cs

- `Reached`: What one test reaches, and how long it takes.
- Runs MSTest's tests in this process. It is started with the dependencies of the tests, so does not refer to MSTest.
- `Reach`: names: the start of the full names of the tests, or parts of them if they begin with ~, or all but those if they begin with !
- `Reach`: Only once for each number, although each project has its own switch
- `Run`: Writes a line for each fault: its number, and the test that noticed or nothing. Stops early, for a new process to go on, if anything could be left over.
- `GetData`: This attribute only works in MSTest's own runner, so find the member it names
- `MakeContext`: MSTest's class is abstract, so this makes one that does nothing but hold a source of cancellation
- `RunTest`: Its error, or null if it passed. One that has not finished in time is left running.
