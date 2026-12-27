# Notes on the tests

What the tests cannot say for themselves: what each suite is for, and why some cases are there. Notes on the library are in [CODE_NOTES.md](CODE_NOTES.md).

## GraphlessDB.Analyzers.Tests

### Analyzers.Tests/EveryCaseTests.cs

- Covers every case of the files that LEDGER.csv has as Tested, except for the code that is generated. See GeneratedCodeTests.
- `EveryListAndDictionaryIsEqualOnlyToTheSame`: Others mostly have other hash codes. A null at the start is not counted
- `EveryMessageIsLoggedOnceIfItsLevelIs`: Nothing is logged unless there is a path
- `EveryKindOfInvalidSchemaIsReported`: The first, if there are several

### Analyzers.Tests/GeneratedCodeTests.cs

- Generates code from schemas, compiles it, loads it, and checks that it has what the schema says.
- `EveryLineIsAsExpected`: All of the text, so that nothing changes without being seen. GeneratedCode.txt is what it should be.
- `EveryUseThatCannotWorkIsReported`: The compiler says that it can only be on a class. No code is generated for it
- `CheckAll`: Checks that everything the schema says is there, and does what it says.
- `Call`: Calls the generated extension method for this graph, and returns the last part of the query it makes

## GraphlessDB.Core.Tests

### Collections.Tests/EveryCaseTests.cs

- Covers every case of the files that LEDGER.csv has as Tested, which make no requests.
- `Lists`: Every list of up to three of these, so that every way to differ is there
- `EveryListIsEqualOnlyToTheSameList`: Other lists mostly have other hash codes, or finding them would be slow. A null at the start is not counted
- `Dictionaries`: Every dictionary of up to two of these
- `SameHash`: The keys have the same hash code, so that the order they are added in is the order they are read in
- `EveryKindOfStructureIsComparedByItsContents`: Lists that differ only in order, or that have an item twice, can have the same hash code
- `EveryPartOfAGraphIsKept`: Those that are not the start of any edge
- `Show`: Each node and its children in order, from the root. Fails if an edge is not known from both of its ends
- `EveryPartOfATreeIsKept`: Whatever would not be a tree
- `EveryPartOfATreeIsFound`: The first from the start, going down before going across
- `EveryKindOfSequenceIsReadInOrder`: Whether a batch is full is decided by CollectionDecision.dfy

### Linq.Tests/TreeBugTests.cs

- One test for each bug found in the core helpers. See src/Verification/BUGS.md.
- `Key`: Text cannot be sorted by this key, and every key has the same hash
- `RandomTreesAreAsTheProofSays`: Makes random trees, and compares them with a list of parents, as Trees.dfy does.
- `RandomTreesAreAsTheProofSays`: Added to itself with other keys, it is there twice

### Text.Tests/Utf8TextTests.cs

- `SortsAsTheBytesDo`: Verification/KeyText.dfy proves this for one character
- `EveryCaseOfTwoTextsIsCompared`: Around each limit where the order of units changes, and with none, one or more before it
- `EveryHalfOfACharacterIsReplaced`: Not test data, as MSTest would change them

### Threading.Tests/RetryTests.cs

- `RunAsync`: Runs with or without a value, which must behave the same

## GraphlessDB.Domain.Tests

### Domain.Graph.Services.Tests/EveryRequestTests.cs

- Exactly which requests each call makes to the store, and what it does with unusual responses and arguments. src/Verification/tla/GraphCalls.tla specifies the order of the requests.
- `ClearReadsAndDeletesAPageAtATime`: A page can be empty, and then there is nothing to delete
- `EntitiesAreReadWithOneRequest`: Not consistent unless it says so
- `EntitiesAreReadWithOneRequest`: Nothing is read for nothing
- `PagesAreReadFromTheIndexAndThenTheTable`: The index has a row that is no longer there, and one that is there, for the same node
- `RowsThatTheirNodeDoesNotHaveAreLookedForInTheTable`: The second is for a node that is not there, and needs no more to be read
- `ValuesAreFilteredOnlyIfTheKeyDoesNotSay`: One request, and what is wanted is all on it, so the next page starts there
- `ValuesAreFilteredOnlyIfTheKeyDoesNotSay`: A page can be empty and not be the last. There is then nowhere to read on from.
- `DeletesLookForOtherEdges`: An edge that is not deleted, or is added
- `DeletesLookForOtherEdges`: The number of its edges matters only if the caller gives it
- `EdgeOfABusyNodeIsReadFromTheOther`: The first two pages of each. All of those for the other node have then been read, and give the rest of the busy one's.
- `LoggingStore`: Writes down each request, with the names of users for their ids. Can also give few rows at a time, or other rows.
- `EmptyPrefix`: Queries for what begins with this find nothing, but say that there is more

### Domain.Graph.Tests/EveryCaseTests.cs

- Every case of the files that src/Verification/LEDGER.csv says are tested. They make no requests, and the decisions that they make are proved.
- `CheckPredicate`: value: which part is the value of a property, and can be anything
- `CheckPredicate`: Too few parts, too many, and the name of another kind
- `EveryPartOfAnEdgeKeyIsComparedInTurn`: Another with the same parts
- `EveryMutationTokenFitsAndIsDifferent`: 0- and 34 characters is the most that fits
- `EveryIdStaysInItsPartition`: --- Partitions, numbers and values ---
- `EveryIdStaysInItsPartition`: Worked out separately, as rows would not be found if a node's partition changed
- `Bracketed`: A type of the caller's own that is written differently in each language
- `EveryLayoutOfANumberIsWrittenAndReadBack`: The exact text, for each layout: digits only, zeros added, a point among them or before them, and one digit before it
- `EveryEntityIsWrittenAndReadBackByTheRightContext`: Only for the type that it is for
- `EveryRowOfAnEntityIsMadeAndReadBack`: Only those that can be queried have rows, and some never do
- `EveryRowOfAnEntityIsMadeAndReadBack`: Empty, short, as long as fits, too long, and with a character that is cut or broken
- `Show`: The lists are equal only if they are the same list
- `EveryPartOfAConnectionIsTaken`: Its cursors can be those of rows whose nodes have been deleted, so they are kept if nothing is left out
- `EveryPartOfAConnectionIsTaken`: Cursors are not in order, as they are encoded
- `EveryPartOfAConnectionIsTaken`: Whether there was more already is kept, and what is left out is more
- `EveryPartOfAConnectionIsTaken`: What there was already is kept

### Domain.Graph.Tests/GraphValuesTests.cs

- `Bug77DifferentMutationsHaveDifferentTokens`: Trying the same mutation again must give the same tokens
- `Bug82NumbersSortInOrder`: The numbers are not test data, as MSTest would make -1.0 an integer
- `RandomNumbersSortInOrder`: Verification/Numbers.dfy proves this of the text, and this checks that the text is what SortableNumber writes
- `Bug154EveryValueSortsInOrderInEveryLanguage`: Each language writes some of these differently, and the same text must be stored whichever it is
- `OrdinaryNumbersAreStoredAsTheyWere`: Changing how a number is stored means that rows already stored are not found
- `RandomKeysAreReadBackAsTheyWereWritten`: Verification/KeyText.dfy proves that they can be read back

## GraphlessDB.Query.Tests

### Query.Services.Tests/FilterCaseTests.cs

- Which part of each filter and order the store is given, and what is read to check the rest.
- `NodesAreReadByTheOrderOrElseByTheFirstFilterThatCanBe`: Filters that hold another filter come after the others.
- `NodesAreReadByTheOrderOrElseByTheFirstFilterThatCanBe`: What cannot be read is not part of the filter
- `TheDataLayerCanChangeTheFilterAndLeaveNodesOut`: It is not asked when there is no filter, or when the node does not match it
- `Graph`: Every node has the edge to b, or from it, and every node is found unless they are missing

### Query.Services.Tests/GraphQueryExecutionServiceTests.cs

- `MutateAsyncThrowsOperationCanceledExceptionWhenCancelledWithoutException`: As .NET code expects, and with the token, so that a caller can tell that it was their own

### Query.Services.Tests/MessageLog.cs

- Keeps the messages that are logged.

### Query.Services.Tests/MutationTests.cs

- When a mutation is tried again, and how long it waits first, with a clock that only goes on when it waits. src/Verification/tla/Retries.tla specifies the same.
- `CancelledAfterWait`: It is cancelled when the wait has just ended
- `CreateTimer`: What was registered last runs first, so the wait has ended when it hears of it
- `Mutate`: The wait of 0.2 seconds ends at exactly a minute, or just after it
- `ItUsesTheTimeOfTheSystemByDefault`: The timer may be a little early

### Query.Services.Tests/QueryRequestTests.Cursors.cs

- `Chain`: Each query is the only child of the one before it
- `FirstAndSingleReadNoMoreThanTheyNeed`: An edge without a node, and nothing after a cursor
- `FirstReadsForwardUnlessItIsThePage`: Below a node of one edge, which is not a connection
- `WhatWasDeletedAtACursorIsLeftOut`: The node: its other edges are not read, and nor is the cursor used for another node
- `WhatWasDeletedAtACursorIsLeftOut`: The edge, when both of its nodes are wanted
- `ANodeThatMovesIsReadFromTheStart`: The node of the cursor is found again after it
- `OnlyThePageHasTheCursorAndTheDirection`: Another connection can start at a cursor, until the page has one
- `AZipReadsEachSideOnlyWhenItNeedsIt`: The other side has not been read, or is left out
- `AZipReadsEachSideOnlyWhenItNeedsIt`: Both sides have been read
- `NothingMoreIsReadOnceItIsCancelled`: The edges of a node are cancelled between their pages too
- `CancelAsync`: Cancels it when it has made this many requests

### Query.Services.Tests/QueryRequestTests.Queries.cs

- `PagesOfNodesAskOnlyForWhatTheyNeed`: A page that is read backward starts with the last item
- `PagesOfNodesAskOnlyForWhatTheyNeed`: A filter that is applied afterwards reads as many at a time as it is told, until the page is full and it has seen one more
- `PagesOfEdgesAskOnlyForWhatTheyNeed`: Nothing has to be read for edges that are not there
- `NodesOfEdgesReadOneMoreEdgeThanThePage`: Both ends of an edge are read, and only the first time that each is found
- `NodesOfEdgesReadOneMoreEdgeThanThePage`: An edge has all of the options that its query was given

### Query.Services.Tests/QueryRequestTests.cs

- Exactly which requests each query makes to the graph, and what it does with unusual answers and cursors. src/Verification/tla/QueryCalls.tla specifies the order of the requests.
- `_change`: Changes what is answered, if it is for a request of this type
- `PutFourAsync`: a, b, c and d, where each likes those after it
- `AssertPage`: What a page has, and whether there is more either way

### Query.Tests/EveryCaseTests.cs

- Covers every case of the files that LEDGER.csv has as Tested, which make no requests.
- `EveryQuery`: Every kind of query that there is, so that a new one must be dealt with too
- `Show`: What each property of a query is, in order, with one of them changed
- `EveryPartOfAQueryIsChangedOnlyAsAsked`: The connection that a page is for is the first one from the root, by way of the first child
- `EveryFilterMatchesWhatItSays`: Each filter, and which of these it matches

### Query.Tests/EveryFluentQueryTests.cs

- Which query each method adds, with its default options and with others.
- `Check`: The query that was added must be the root, and what it was added to must be below it
- `CheckEdges`: With the default options, and with others
- `PartsOfListsAreAdded`: The same query can be on both sides, and each has its own keys

## GraphlessDB.Storage.DynamoDB.Tests

### DynamoDB.Storage.Services.Tests/AmazonDynamoDBRDFTripleStoreTests.cs

- `Bug55UnprocessedDeletesAreRequestedAgain`: Only the first is done if the rest are left unprocessed
- `QueryRDFTriplesAsyncOnlyReportsANextPageIfThereIsOne`: DynamoDB sets LastEvaluatedKey whenever the limit is reached, even if there are no more items
- `QueryRDFTriplesAsyncReturnsResults`: DynamoDB can say that there may be more items when there are not
- `Bug127WriteRolledBackByAnotherProcessCanBeRetried`: The graph tries again after this exception, but not after others

### DynamoDB.Storage.Services.Tests/DynamoDBLocalGraphTable.cs

- `TryCreateClient`: The credentials are not real, so this cannot reach an AWS account

### DynamoDB.Storage.Services.Tests/GraphContractDynamoDBLocalTests.cs

- Runs the graph contract tests against DynamoDB Local. They are skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.

### DynamoDB.Storage.Services.Tests/GraphDBDynamoDBLocalTests.cs

- Runs the graph tests against DynamoDB Local. They are skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.

### DynamoDB.Storage.Services.Tests/RDFTripleStoreDynamoDBLocalTests.cs

- Makes the same random requests to `InMemoryRDFTripleStore` and to the DynamoDB store on DynamoDB Local, and checks that they respond alike. Skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.

### DynamoDB.Storage.Services.Tests/StoreComparison.cs

- Makes the same random requests to two stores, and checks that they respond alike.
- `RunAsync`: The table may hold the items of other runs, so scans are compared only if it does not
- `RunAsync`: DynamoDB does not define where the start falls among entries that have its predicate
- `OutcomeAsync`: The type of exception matters only for concurrency, as that is what callers retry
- `PagesAsync`: Reads every page. DynamoDB does not define the order of index entries that have the same key.

### DynamoDB.Tests/BatchWriteItemTests.cs

- `BusyDynamoDB`: DynamoDB, apart from anything but batch writes, of which it does only some at first
- `Bug140RetriesEndIfDynamoDBStaysBusy`: So that it fails, rather than hangs, if they do not
- `EveryWriteIsInOneBatch`: Each once, in order, and for its own table
- `EveryWriteIsInOneBatch`: Full apart from the last, which is not empty

### DynamoDB.Tests/TableSchemaServiceTests.cs

- `Bug141TableCanBeNamedByItsArn`: It accepts either, and always returns the name

### DynamoDB.Transactions.Internal.Tests/AmazonDynamoDBWithTransactionsTests.cs

- `CreateDetails`: One for each item, as the real service has
- `RunHouseKeepingAsyncDoesNotReportATransactionThatWasKeptAsRemoved`: Another process changed it after it was listed
- `ResumeTransactionAsyncWithoutEventHandlerDoesNotInvokeHandler`: No OnResumeTransactionFinishAsync set

### DynamoDB.Transactions.Internal.Tests/ItemProjectionDynamoDBLocalTests.cs

- Checks that ItemProjection does the same as DynamoDB.
- `MatchesDynamoDB`: DynamoDB rejects names that are not used

### DynamoDB.Transactions.Tests/AttributeValueConverterTests.cs

- `CanReadBinaryWrittenByEarlierVersions`: They wrote it as text, so a transaction started before an upgrade has it in this form

### DynamoDB.Transactions.Tests/CommittedIsolatedGetItemServiceTests.cs

- `BatchGetItemAsyncReturnsUnprocessedKeysAsRequested`: DynamoDB returns the unprocessed part of the request it was sent

### DynamoDB.Transactions.Tests/DefaultItemImageStoreTests.cs

- `Bug133ImagesAreOnlyAddedToAnActiveTransaction`: The caller finds out that the transaction is finished when it next reads it

### DynamoDB.Transactions.Tests/DynamoDBLocalTests.cs

- Runs every test in `DynamoDBTransactionIntegrationTests` against DynamoDB Local. They are skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set. See utils/run-integration-tests.sh.
- `ClassInitializeAsync`: The credentials are not real, so this cannot reach an AWS account
- `CreateTableAsync`: Writing a value of the wrong type to an index key is rejected, which FailValidationInApply relies on

### DynamoDB.Transactions.Tests/DynamoDBTransactionIntegrationTests.cs

- `GetItemCommittedConcurrentCommit`: Test reading an item while simulating another transaction committing concurrently. To do this we skip cleanup, make the item image appear to be deleted, and then make the reader get the uncommitted version of the transaction row for the first read and then actual updated version for later reads.
- `GetItemCommittedConcurrentCommit`: Return true to skip a commit if the transaction is T1 This will skip cleaning up the transaction so we can validate reading.
- `ShouldNotApplyAfterRollback`: Now start a new transaction involving key1 and make sure it will complete
- `ShouldNotApplyAfterRollbackAndDeleted`: Very similar to "shouldNotApplyAfterRollback" except the transaction is rolled back and then deleted.
- `ShouldNotApplyAfterRollbackAndDeleted`: Now start a new transaction involving key1 and make sure it will complete
- `ShouldNotApplyAfterRollbackAndDeletedAndLeftLocked`: Very similar to "shouldNotApplyAfterRollbackAndDeleted" except the lock is broken by a new transaction, not t1
- `ShouldNotApplyAfterRollbackAndDeletedAndLeftLocked`: A deleted transaction can no longer take a lock (bug 7 in src/Verification/BUGS.md)
- `ShouldNotApplyAfterRollbackAndDeletedAndLeftLocked`: Earlier versions could, so there may be items that were left locked
- `ShouldNotApplyAfterRollbackAndDeletedAndLeftLocked`: Now start a new transaction involving key1 and make sure it will complete
- `RollbackAfterReadLockUpgradeAttempt`: the schedule that this replays

  ```text
  After getting a read lock, attempt to write an update to the item.
  This will succeed in apply to the item, but will fail when trying to update the transaction item.
  Scenario:
  p1                    t1        i1           t2                 p2
  ---- insert ---------->
  --add get i1  -------->
  --read lock+transient----------->
                                                <---------insert---
                                                <-----add get i1---
                                  <--------------------read i1 ----  (conflict detected)
                        <------------------------------read t1 ----  (going to roll it back)
  -- add update i1 ----->
  ---update i1  ------------------>
                        <------------------------------rollback t1-

       Everything so far is fine, but this sets the stage for where the bug was

                                 X <-------------release read lock-
       This is where the bug used to be. p2 assumed t1 had a read lock
       on i1 and tried to do an optimized unlock, resulting in i1
       being stuck with a lock until manual lock busting.
       The correct behavior is for p2 not to assume that t1 has a read
       lock and always follow the right rollback procedures.
  ```
- `RollbackAfterReadLockUpgradeAttempt`: the main thread waits on this for t2 to signal that it's ready
- `RollbackAfterReadLockUpgradeAttempt`: the main thread waits on this for t2 to finish with its rollback of t1
- `RollbackAfterReadLockUpgradeAttempt`: Signal to the main thread that t2 has loaded the transaction record.
- `RollbackAfterReadLockUpgradeAttempt`: Wait for the main thread to upgrade key1 to a write lock (but we won't know about it)
- `RollbackAfterReadLockUpgradeAttempt`: This will stop pause on waitAfterResumeTransaction once it finds that key1 is already locked by t1.
- `RollbackAfterReadLockUpgradeAttempt`: Wait for t2 to get to the point where it loaded the t1 transaction record.
- `Failover`: If this attempted to apply again, this would fail because of the failing client
- `QuickPutToLockedItemAsync`: The transaction that holds the lock must be rolled back, not have its item overwritten while it is active

### DynamoDB.Transactions.Tests/InMemoryIntegrationTests.cs

- Runs every test in `DynamoDBTransactionIntegrationTests` against `InMemoryDynamoDB`. As `DynamoDBLocalTests` runs the same tests, this also shows that the two behave alike.

### DynamoDB.Transactions.Tests/IntegrationTestRunner.cs

- Runs the tests in `DynamoDBTransactionIntegrationTests` against any DynamoDB client.
- `RunAsync`: The tests expect conflicts to be resolved at once, not after the other transaction has gone stale

### DynamoDB.Transactions.Tests/TestAssertService.cs

- `AssertItemLockedAsync`: Also verify that it is locked in the transaction record
- `AssertOldItemImageAsync`: does not work for Set AttributeValue types (DynamoDB does not preserve ordering)

### DynamoDB.Transactions.Tests/UnCommittedIsolatedGetItemServiceTests.cs

- `BatchGetItemAsyncReturnsUnprocessedKeysAsRequested`: DynamoDB returns the unprocessed part of the request it was sent

### DynamoDB/FailingAmazonDynamoDBOptions.cs

- `RequestsToFail`: Any requests added to this set will throw a FailedYourRequestException when called.
- `GetRequestsToTreatAsDeleted`: Any requests added to this set will return a null item when called
- `GetRequestsToStub`: Any requests with keys in this set will return the queue of responses in order. When the end of the queue is reached further requests will be passed to the DynamoDB client.

### Storage.Services.DynamoDB.Tests/AmazonDynamoDBRDFTripleIntegrityCheckerTests.cs

- `Bug145AnEdgeToANodeThatWasOnlyJustWrittenIsNotAnError`: Whatever is reported can be given to RemoveRdfTriplesAsync
- `Bug146ClearingGivesUpIfDynamoDBStaysBusy`: So that it fails, rather than hangs, if it does not
- `ScansThatLag`: Scans that do not find what is held back, unless they are consistent

### Verification.Tests/BusyTransactionTests.cs

- Checks on the library what Transactions.tla says about callers. Clients write to the same items at once, while DynamoDB cancels requests because items are busy, clients crash, and housekeeping removes transactions as soon as they finish. Whoever is told that a write succeeded must find all of it, and whoever is told that it failed must find none.
- `CallersAreToldTheTruth`: Otherwise this would show nothing
- `RunAsync`: Each write adds a different power of 2, so an item's value shows which writes it has

### Verification.Tests/ConversionTests.cs

- Covers every case of the files that LEDGER.csv has as Tested, which only convert between formats.
- `Values`: One of every kind of value, with the edges of each. The lists and maps contain all of those before them.
- `EveryRDFTripleSurvivesBeingStored`: Items without these can be read
- `EveryRDFTripleSurvivesBeingStored`: But not without any of the others
- `EveryKindOfRequestGivesItsTableAndReturnValues`: More than one table, none, and no kind of write
- `EveryAttributeValueSurvivesBeingMadeImmutable`: A set of one, which Values() only has of some kinds
- `Bug151EqualMapsAreEqualInAnyOrder`: The second name has a soft hyphen, which most languages ignore when they sort
- `EveryAttributeValueSurvivesBeingStoredAsJson`: A set of one, which Values() only has of some kinds
- `EveryAttributeValueSurvivesBeingStoredAsJson`: As written by earlier versions
- `EveryAttributeValueSurvivesBeingStoredAsJson`: The serializer writes null itself, and always has all of the text to read
- `EveryAttributeValueSurvivesBeingStoredAsJson`: Every kind of token where it does not belong
- `EveryCancellationReasonIsPutInRequestOrder`: Every way to send some of three items, in any order.
- `EveryLockedExpressionDefinesWhatItUses`: DynamoDB rejects a request that uses a name or value it does not define, or defines one that it does not use.
- `EveryLockedExpressionDefinesWhatItUses`: The request is one that DynamoDB would accept
- `EveryKindOfProjectionIsApplied`: ItemProjectionDynamoDBLocalTests has the same, checked against DynamoDB.
- `EveryKindOfProjectionIsApplied`: The key is asked for as well, unless it already is, and then removed
- `ShowRequest`: Every property that is set, whatever the type of the request

### Verification.Tests/Fake.cs

- Answers every call to an interface with one function, which is given the name of the method and its arguments.

### Verification.Tests/GraphCallTraceTests.cs

- Records what the graph asks its store for, for TLC to check that GraphCalls.tla allows it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
- `GraphRunsAreRecorded`: Rows and contents have the same numbers in every run
- `Names`: Numbers for rows, in the order of their predicates, and for what they contain.
- `GetRankText`: What comes after the prefix of a query for edges is the same in both directions
- `ToRow`: The content, and the two numbers of the version
- `Recording`: Three callers at once, which run freely, of a graph with a few users who like each other.
- `_rows`: What each row has been. The last is what it is.
- `RowsOf`: The rows that a user with each content has for its properties
- `RunAsync`: The others start with some of the users there
- `GetAsync`: Nodes or edges by their keys, some of which are there and some not
- `PageOfEdgesAsync`: The edges of some users, in either direction or both
- `PagesAsync`: Some pages, each after the last
- `PagesAsync`: Where the query starts, which might not have a row
- `GetRest`: What follows as many parts as the prefix has
- `PickFilter`: Only the first 100 characters of a value are in a key
- `PutAsync`: Mostly between users who are there or are put
- `PutAsync`: Often with all the edges of what is deleted
- `PutAsync`: Mostly without checks for the nodes that have none, as otherwise most are refused
- `ToPart`: Every row for a property of the edge in one direction has one in the other
- `PickUser`: Mostly as it is, but sometimes as it was
- `ToContents`: Of a node, without its version, which the store changes separately
- `ToContents`: The value of a property begins with =, so that those which fit a filter can be found
- `MakeOld`: Rows as an earlier version of the library wrote them: some for properties have other keys, and edges have no stamp
- `MakeOld`: It is not there while the graph is being cleared
- `Query`: Most runs have fewer than 300. One that gets this far never ends.
- `Query`: Those who want every row have to read on
- `Store`: Does each request at one moment, which other requests can come before.
- `Filter`: The beginning of the keys that are wanted, and which values are if the keys do not say

### Verification.Tests/InMemoryDynamoDB.cs

- A DynamoDB client over `InMemoryTables` supporting just the calls and expressions used by the transaction protocol. Anything else throws, so that a test cannot pass by an expression being ignored. InMemoryIntegrationTests runs the same tests against this as DynamoDBLocalTests does against DynamoDB Local. Known differences: it rejects only some reserved words, and has no size or throughput limits.
- `Create`: beforeRequest runs before each request is executed, which lets a test pause this client there. afterRequest runs before anything else can happen, with the exception if it failed, and can throw one instead of giving the response. isUnprocessed can leave part of a batch for the caller to ask for again.
- `BatchGetAsync`: DynamoDB reads each item of a batch on its own, so others can write in between
- `BatchGet`: DynamoDB does not return items in the order requested, and leaves out those that do not exist
- `TransactWrite`: Only returned if asked for
- `s_reservedWords`: Some of the words that DynamoDB does not allow as names in expressions
- `CheckNames`: Every name and value must be used, and every one used must be given

### Verification.Tests/InMemoryTables.cs

- `InMemoryTables`: The rows behind one or more `InMemoryDynamoDB` clients. All tables use a single string hash key.
- `IndexKeyNamesByTable`: A string attribute which is the key of an index, for tables that have one
- `RunAlone`: Nothing else reads or writes meanwhile, as each DynamoDB request happens at one instant
- `Write`: Applies every write, or none of them. Returns the outcome of each, in order.
- `Clone`: Rows are copied in and out, as they would be by a network call

### Verification.Tests/RowWrite.cs

- `RowWrite`: Update is null if the row is only checked, and returns null to delete it

### Verification.Tests/InMemoryStoreContractTests.cs

- `ReadsLagIfAskedTo`: As DynamoDB can, so that the tests which use this show what would happen there
- `ReadsLagIfAskedTo`: The index lags, whatever was asked for

### Verification.Tests/CachedStoreContractTests.cs

- `Bug58FailedWriteForgetsWhatItWasBasedOn`: Another process changes it, or the write is made but its response is lost
- `Bug60SlowReadDoesNotHideALaterWrite`: The write is made after the read, but before the read returns
- `Bug129SlowReadDoesNotReplaceANewerOne`: Another process writes after the first read, and another call in the scope sees it before that one returns
- `Bug129ScopesNeverGoBackInTime`: Several calls at once in a scope, while another process writes, in every order that the seeds lead to
- `Bug129ScopesNeverGoBackInTime`: The newest that each kind of read must return
- `EdgesVersion`: It may not have been there yet
- `CountAsync`: By subject, by partition, and in a scan

### Verification.Tests/FileBasedStoreContractTests.cs

- `Bug53DamagedFileIsReportedAndKept`: Otherwise the next write would delete for good what could not be read

### Verification.Tests/IntegrityCaseTests.cs

- Which items the integrity check reports, for every kind of predicate, and the exact requests it makes.
- `Checker`: Each page but the last has a key for the next
- `EveryPropertyAndEdgeOfAMissingNodeIsReported`: Its other items are not, and nor are those of a node that is there

### Verification.Tests/LockProtocolTests.cs

- Runs the real transaction code over an in-memory DynamoDB, including the schedules in src/Verification/Counterexamples.dfy which used to corrupt data. Bug numbers refer to src/Verification/BUGS.md.
- `Bug6KeptBackupIsRestoredByRollback`: Any further request first applies the outstanding write, using the backup which is already there
- `Bug8LockIsTakenWhenItsStaleOwnerCommitsDuringConflictResolution`: The owner looks abandoned, so the client tries to roll it back, but it commits just before that

### Verification.Tests/LockReleaseConformanceTests.cs

- ToReleaseLockTransactWriteItem converts its input for GuardedRelease, which is generated from src/Verification/LockDecision.dfy, and converts the decision to a request. This checks both conversions for every input, against a table printed by the Dafny. To change the decision, change the Dafny and run utils/run-verification.sh, which regenerates the C# and the table.

### Verification.Tests/PausingStore.cs

- Runs something between a store's response and its caller receiving it.

### Verification.Tests/QueryCallTraceTests.cs

- Records what queries ask the graph for, for TLC to check that QueryCalls.tla allows it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
- `QueryRunsAreRecorded`: Things have the same numbers in every run. Each line is written twice, as the first time finds what there is to number.
- `Names`: Numbers for nodes and edges, for what they contain, and for the parts of cursors.
- `Part`: A part of a query, as the specification has it.
- `Fit`: A filter, as the specification has it. Each part of it has steps.
- `UserWithEdgesFilter`: The users that a user likes, or that like the user, must all match
- `Recording`: Three callers at once, which run freely, of a graph with a few users who like each other.
- `RunAsync`: The others start with something there
- `PassAsync`: Puts, clears and housekeeping, which go on to the graph or the store as they are
- `Describe`: What a put is for. An id that it was not given is any new one.
- `AskAsync`: An answer from the graph, which other requests can come before
- `RandomNodes`: The rows of the property are read if there is an order, or something in the filter that the store can do
- `RandomFilter`: A filter, what it means, and the part of it that the store can do
- `RandomEnds`: In the order of the properties, each with the node that the edge goes in from before the one that it goes out to
- `RandomEdgeFilter`: The store cannot look for one of several beginnings of an edge's property
- `Graph`: Records each request to the graph with its answer.
- `Store`: Records housekeeping, which goes to the store and not to the graph.

### Verification.Tests/RandomTransactionTests.cs

- Runs the real library through random interleavings of what Transactions.dfy proves for every one. Clients add to several items at once, one database call at a time in a random order, and crash at random. Any client can continue or finish a transaction that another began. Afterwards each item must hold exactly what the committed transactions added to it.
- `ItemsHoldExactlyWhatWasCommitted`: Otherwise this would show nothing
- `RunAsync`: Housekeeping finishes whatever was abandoned
- `RunAsync`: A request may have been added even though the client that made it crashed
- `RunClientAsync`: Makes three transactions, each adding to some items in one or more requests, any of which any client can make
- `RunClientAsync`: Sometimes two clients finish it at once, and may disagree
- `TryAsync`: Whether it succeeded, rather than crashing or being stopped by another transaction
- `Scheduler`: Holds every database call until it is chosen. Everything runs on one thread, so a seed always gives the same run.

### Verification.Tests/ReadProtocolTests.cs

- Reads at each isolation level while other transactions are part way through, over an in-memory DynamoDB. Bug numbers refer to src/Verification/BUGS.md.
- `Bug21BatchReadReturnsTheRightItems`: DynamoDB leaves out items that do not exist, and returns the rest in any order
- `Bug26DeletedItemIsGoneOnceItsTransactionCommits`: Stop after committing, but before releasing the locks
- `Bug28UncommittedTransactReadHidesTransactionDetails`: Locks a key that does not exist, which saves a placeholder
- `TransactReadIsAllOrNothingWheneverTheTransactionFinishes`: Commits or rolls back between every pair of requests the reader makes, with every kind of lock.
- `TransactReadIsAllOrNothingWheneverTheTransactionFinishes`: Replaces the items, and with them any locks left by the last schedule
- `FinishAsync`: Leaves the locks in place
- `Bug30LateBackupDoesNotSaveAnotherTransactionsValue`: The client stalls between locking the item and backing it up

### Verification.Tests/RequestValidationTests.cs

- Which requests a transaction refuses, before it asks DynamoDB for anything, for every kind of request.
- `Parts`: The parts that requests have in common
- `SendAsync`: Why it was refused, or nothing if it got as far as asking for the transaction

### Verification.Tests/RetryTraceTests.cs

- Records what is tried again after an error, for TLC to check that Retries.tla allows it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
- `Recording`: A caller who does several things in turn, with a clock that only goes on when it waits.
- `CreateTimer`: A wait, which can be cancelled while it goes on or just as it ends
- `CreateTimer`: What is registered last is called first, and by then it is cancelled
- `AddWait`: How long the next one is, if there was one before something else began
- `RunAsync`: A wait that is cancelled throws this, and otherwise nothing was tried

### Verification.Tests/StoreCallTraceTests.cs

- Records what the stores and the integrity checker do, for TLC to check that StoreCalls.tla and KeySchemas.tla allow it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
- `Missing`: Of a condition or write in StoreCalls.tla
- `StoreRunsAreRecorded`: At once, as most of the time is spent waiting to try again
- `Client`: Calls the handler with each request, which other requests can come between.
- `Recording`: Three callers at once, which run freely, of a store with numbered items. Each item has a new value whenever it is written.
- `Recording`: In tenths. Some runs have a DynamoDB that is so busy that calls give up.
- `Recording`: Without the cache, which StoreTraceTests records
- `_table`: What DynamoDB has, and has had. Of the other stores, only roughly what they have.
- `GetKeyCount`: More than one batch of keys has in DynamoDB
- `CheckAsync`: An item that has a property but no node is reported, so all of them are
- `WriteAsync`: Whatever it probably is, or else anything
- `IsConsistent`: Whether a read can lag that asks for this
- `Handle`: Most runs have fewer than 300. One that gets this far never ends.
- `Handle`: Another process can write at any time, and lock items that do not exist. The checker makes none itself.
- `ReadRows`: DynamoDB can stop anywhere, and always says that there may be more if the limit is reached
- `ToSubjectNumber`: Items are in the same order by subject and then predicate, and by predicate alone
- `FromItem`: The checker does not ask for the version
- `KeyRecording`: Three callers at once that need the keys of two tables, of a DynamoDB that sometimes fails. Some give up.
- `Tables`: The second is asked for by its ARN, but DynamoDB answers with its name

### Verification.Tests/StoreContractDynamoDBLocalTests.cs

- Skipped unless GRAPHLESSDB_DYNAMODB_ENDPOINT is set.
- `Bug57PlaceholdersAreNotCounted`: An x is an item that does not exist, but which a transaction has locked
- `Bug57PageIsFullEvenIfTheItemsAreLarge`: DynamoDB returns at most 1 MB at a time

### Verification.Tests/StoreContractTests.cs

- What StoreContract.dfy says that a store does, checked on each of them. Tests are named after the bugs in src/Verification/BUGS.md.
- `_run`: Tests share a table on DynamoDB
- `Bug51PagingContinuesIfTheLastItemIsDeleted`: ClearAsync deletes what it has read before reading more, for example
- `Bug142HalfACharacterIsTheSameInEveryWrite`: DynamoDB is sent UTF-8, in which half of a character becomes U+FFFD
- `Bug143HalfACharacterIsReadAsItWasWritten`: Whichever way it is written, a read that need not be consistent sees what this scope wrote

### Verification.Tests/StoreRequestTests.cs

- The exact requests that the store makes of DynamoDB. The tests of its contract say that what comes back is right, but only against a database that is never behind, busy or asked to count what it does.
- `QueriesSayWhichItemsTheyAreFor`: An index cannot be read consistently
- `PagesAreReadUntilThereIsOneMoreItemThanWasAskedFor`: One of the first page is only a lock

### Verification.Tests/StoreTraceTests.cs

- Records what the cache and the event processors do, for TLC to check that ScopeCache.tla and Events.tla allow it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
- `CacheRunsAreRecorded`: Each run has reads of an item, a subject and everything, and each of those is one run of the specification
- `CacheRecording`: Several calls at once in a scope, on a store that lags. A call goes on when the scheduler lets it, and nothing else runs until it waits again, so what is recorded is the order in which things happened.
- `ReadAsync`: DynamoDB cannot read these consistently, so ScopeCache.tla does not describe them. They make no difference to the others.
- `ReadAsync`: Which of the versions so far the store returns
- `WaitAsync`: The rest of the call then runs before SetResult returns
- `WriteRDFTriplesAsync`: One that fails may have been made
- `Call`: Kind is of an item, a subject, everything, or a partition
- `EventRecording`: Several calls at once to process the events of one node, while it is written and the handler sometimes fails. Event n is version n - 1. The stores, readers and processors are the real ones.
- `EventRecording`: The old node has to be read consistently
- `RunAsync`: Whatever failed is handled in the end
- `CheckLength`: Most runs have fewer than 100. One that gets this far never ends.
- `GetLeaving`: The calls whose next line says that they were cancelled
- `OnNodeEventAsync`: It does nothing, as its turn could never come
- `CallAsync`: Recorded when the events were put back
- `PutAsync`: A node is written with the row of its version, which is not an event
- `OnWritten`: Each is recorded at the same time as it is done

### Verification.Tests/TraceTests.cs

- Records what the library does while clients read and write the same items at once, for TLC to check that Transactions.tla allows it. utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
- `BusyItemAttempts`: As many as the library makes
- `MaxLines`: Most runs have fewer than 100. One that gets this far is going round in circles.
- `RunsAreRecorded`: What each client does: the first letter of Update, Put, Delete, Get or Check, and then the item. A quick client's are written in one request, and others in batches of 2. A client that only gets makes a read, and others a write. With | between them, the client makes each request itself, and then commits. A client that starts with + commits even after a request fails, and =c1 only commits the transaction of c1. ?e, ?m or ?u is a condition: that the item exists, is missing, or is unwritten. >o or >n returns the old or new item. Then the items that do not exist at the start, and those that each reader reads without locks: at one instant, or with * in a batch. Those that are not committed are read with ~ in a batch, or with ^ at one instant.
- `RunsAreRecorded`: Before anything is asserted, as TLC may be able to say what went wrong
- `WriteAsync`: Without TLCEval, TLC works out all of the runs again whenever it looks at one line
- `Kind`: Those of requests, and then what happens to a call
- `Op`: What a request does to one item
- `Client`: IsOwn is whether it makes the requests of its transaction itself, and Of is whose transaction it commits
- `Recording`: One run. Requests are made one at a time, in a random order.
- `_calm`: In half of the runs little goes wrong, so that long transactions get far
- `TakeNext`: Which process makes its request. Sometimes one has to wait while the others do many things, which is when locks are lost and transactions disappear.
- `CallAsync`: The response to a commit or rollback is lost
- `CallOwnAsync`: As TransactWriteItemsAsync does, but for any requests
- `CallOwnAsync`: Now, because a wrong one matters even if the transaction then fails
- `RequestAsync`: This returns nothing if it succeeds, whatever is asked of it
- `ResumeAsync`: Another process that commits the transaction, at any point after it has begun
- `ToResponse`: What a caller can tell from an exception, and the items it was given if a condition of these failed
- `ReadItemsAsync`: Not through Db, which refuses batch reads at an isolation level
- `ReadItemsAsync`: Those that do not exist are left out, and so are those that the caller has to ask for again
- `ToAnswer`: Those of each request, leaving out any that returned nothing
- `ToAnswer`: A row that is only there to be locked must not be returned, so is not taken for an item that does not exist
- `KeepHouseAsync`: One transaction at a time, as Transactions.tla has one housekeeper. Runs differ in how often it interrupts a client.
- `ThrowIfBusy`: A write of one item is refused if a transaction is writing it
- `IsBusy`: An item is often busy once, and sometimes for so long that the client gives up
- `IsAboutTheTable`: It asks for the name of the key, which does not change, so it is not recorded
- `GetItems`: Those that it reads or writes, so that TLC does not have to try each possibility.
- `IsDecision`: Whether it is the one that commits or rolls back, and not one that adds a request or finishes
- `GetDatabase`: The first request makes the second version of a transaction
- `ToValue`: An item that exists has a number, and a row without one is only there to be locked

### Verification.Tests/TransactionClient.cs

- One process: its own service scope and caches, over shared tables.
- `IsUnprocessed`: Whether to leave part of a batch for the caller to ask for again.

### Verification.Tests/TransactionPartsTests.cs

- The exact requests that the parts of a transaction make, and what they do with each answer. The specifications say that this is enough, and assume that reads are consistent, that pages are followed and that items are matched by key.
- `RequestsAreInTheOrderThatTheyWereMade`: DynamoDB returns a set in any order
- `TheKeysOfATableAreAskedForOnce`: Those that are known do not wait for those that are not
- `TheKeysOfATableAreAskedForOnce`: Requests can go on after it is disposed
- `ItemsAreLockedInTheOrderOfTheirTableAndKey`: In the order that they are to be locked
- `AssertWaits`: Each is from once to twice the least that it can be, as callers wait for different times
- `Locked`: Locked by a transaction, which has written its value if it is applied
- `Committed`: Reads the items from each table given in turn, with the transactions as they are, and those not given are missing
- `ItemsAreReadUpToTenTimes`: The transaction has been removed but the lock has not
- `AnItemIsReadAgainIfItsTransactionHasCommitted`: It may not have been when the item was read. Once it is known to have been, what is read is its value.
- `TheImageOfTheItemItselfIsUsed`: The first time, its image has gone

### Verification.Tests/TransactionProgressTests.cs

- Replays on the library what TLC found in Transactions.tla and Progress.tla. A batch size of 2 makes a write of three items too large for one DynamoDB transaction. As each lock is taken with a check of the transaction, it locks them one at a time. Bug numbers refer to src/Verification/BUGS.md.
- `Bug122CommittedWriteIsNotReportedAsFailed`: It tried again, rather than leaving the items locked
- `Bug124LargeWritesToTheSameItemsDoNotBlockEachOtherForEver`: Each client makes one request in turn, which is what makes them keep getting in each other's way
- `IsRelease`: Locks are released by writes to items that do not check the transaction, once the items have been written
- `Busy`: What DynamoDB answers when another request is writing to the same item

### Verification.Tests/TransactionRequestTests.cs

- The exact requests that whole transactions make, in order. The specifications say which are enough, but a check of a recorded run only fails if the values it records are wrong, and not if a request asks for more, or less, than it should.
- `With`: The expression with its names and values in place, so every one of them has to be there and be right
- `InAnyOrder`: Locks are released in no particular order
- `Fail`: Replaces the requests chosen by a failure
- `ItTriesThreeTimesMoreToChangeATransaction`: Anything else may have worked, so it is for the caller to ask again
- `ItTriesThreeTimesMoreToApplyARequest`: Refused as if the transaction had finished, although it has not
- `ATransactionThatFinishesBeforeARequestIsAppliedIsTidiedUp`: It only gets as far as deciding
- `ReasonsAreInTheOrderOfTheRequest`: One is not backed up, and one is not there to be read
- `LocksAreReleasedAgainIfTheItemsChangeOrAreBusy`: It committed, and what is left can be done later
- `Action`: The guess that it is there is wrong, so there are two

### Verification.Tests/WholeTransactionInMemoryTests.cs

- `Bug47ReadsInATransactionAreConsistent`: The in-memory DynamoDB always reads consistently and ignores tokens, so these look at the requests
- `Bug136LosingTheLockIsNotReportedAsAFailedCondition`: The client stalls just before it applies the request
- `Bug137DeleteIsNotLostWhenAnotherProcessCommitsMeanwhile`: Another process commits while the client is locking the item, and neither can tidy up because the item is busy

### Verification.Tests/WholeTransactionTests.cs

- Whole transactions, with requests of every kind. Run both on the in-memory DynamoDB and on DynamoDB Local, so that a bug found on one is known to exist on the other. Bug numbers refer to src/Verification/BUGS.md.
- `DynamoDB`: The database itself, without transactions.
- `Bug37ConditionWithOrDoesNotBypassTheLock`: Just before the write, the transaction is rolled back and another one commits
- `CommitIncludesARequestAddedMeanwhile`: While the other process makes sure that a has been written, a request to write b is added but not applied
- `Bug41RetryReturnsTheSameValues`: Another process applies the request just before this one locks the item
- `Bug46HouseKeepingReachesEveryTransaction`: Finished transactions are kept for a day, so are not dealt with. Other tests leave some unfinished.
- `LargeWrite`: Too large for one DynamoDB transaction, so it uses locks
- `Bug133BackupIsNotSavedOnceTheTransactionIsFinished`: The client stalls after reading the item and before saving the backup
- `Bug134FailedConditionsAreReportedAsDynamoDBDoes`: As DynamoDB does, there is a reason for each item in the order they were given, and the item as the caller knows it if asked for.
- `Bug134FailedConditionsAreReportedAsDynamoDBDoes`: What is done to the first item is left until later, so it is not in the request that fails
- `Bug138ReadInATransactionThatLostItsLockIsRefused`: The value belongs to another transaction, which may never commit.
- `Bug139LeftoverLockReleasedByAnotherProcessIsNotAFailure`: The lock is left by a transaction whose record is gone. The caller gave no condition, so none can have failed.

## GraphlessDB.Storage.Tests

### Storage.FileBased.Tests/FileBasedNodeEventProcessorTests.cs

- `Bug132EventsAreHandledInOrderByCallsAtOnce`: The handler waits for the first event until another call has had time to handle the second

### Storage.FileBased.Tests/FileBasedRDFTripleStoreTests.cs

- `QueryByPartitionReturnsPredicatesInOrdinalOrder`: Bug 9 in src/Verification/BUGS.md. Paging relies on ordinal order, in which upper case comes first.
- `QueryByPartitionBackwardsContinuesFromCursor`: Bug 10 in src/Verification/BUGS.md

### Storage.InMemory.Tests/InMemoryNodeEventProcessorTests.cs

- `GetNode`: Try to find by key properties for old nodes (version might differ)
- `Bug132EventsAreHandledInOrderByCallsAtOnce`: The handler waits for the first event until another call has had time to handle the second

### Storage.Services.Tests/CacheCaseTests.cs

- Which reads the cache makes, and how, after others and after writes, including those that are made at the same time. src/Verification/Cache.dfy proves that what it returns is never older than what was seen before.
- `AssertRequests`: The requests that reached the store since the last time
- `ItemsAreReadOnceUntilTheyAreWritten`: One that was written here is read consistently, and then so is the whole request
- `QueriesAreReadOnceUntilTheirSubjectIsWritten`: Written before it was read
- `ScansAndPartitionsAreReadOnceUntilAnythingIsWritten`: The index cannot be read consistently
- `TwoReadsAtTheSameTimeAreOnlyRememberedIfTheyAreTheSame`: It is not known which is newer, so it is read again
- `AReadThatBeganBeforeAWriteIsNotRemembered`: They have been read before, so what is known about them changes twice
- `Store`: Answers with what there was when it was asked, but those that are held only when they are let go

### Storage.Services.Tests/OneAtATimeTests.cs

- `OneThatAnActionAsksForIsNotRunUntilTheActionHasEnded`: It goes on after the action has ended, and by then can have a turn of its own

### Storage.Tests/EveryCaseTests.cs

- The tests that src/Verification/LEDGER.csv names for the files that it says are Tested, which cover every case of each.
- `EveryPartOfAPredicateIsFound`: The first two parts can be empty too
- `EveryWriteToATableHasItsEffect`: Without a transaction, a delete has no condition, and nothing else is allowed
- `EveryWriteToATableHasItsEffect`: The first conflict says why
- `Expect`: The table is replaced, never changed
- `Bytes`: Text of which the order is that of the bytes, whatever the library does

### Storage.Tests/LocalStoreTests.cs

- What the in-memory and the file store do alike: the text of requests, and the events of writes.
- `HalfCharactersAreReplacedInEveryRequest`: As it is given to those who handle its event, and as it is read
- `EventsAreHandledUntilItIsCancelled`: The version before it is read consistently, and has no version of its edges

### Storage.Tests/RDFTripleKeyTests.cs

- `Bug144KeysAreSortedAsTheStoresSortThem`: As the stores sort them, which is as UTF-8. In UTF-16, characters from U+10000 come before U+E000.
- `Bug144KeysAreSortedAsTheStoresSortThem`: The first part that differs decides, whatever comes after it
- `Bug144KeysAreSortedAsTheStoresSortThem`: Nothing comes before any key

### Storage.Tests/RDFTripleKeyWithPartitionTests.cs

- `Bug144KeysAreSortedAsTheStoresSortThem`: As the stores sort them, which is as UTF-8. In UTF-16, characters from U+10000 come before U+E000.
- `Bug144KeysAreSortedAsTheStoresSortThem`: The first part that differs decides, whatever comes after it
- `Bug144KeysAreSortedAsTheStoresSortThem`: Nothing comes before any key

## GraphlessDB.Tests

### TestClock.cs

- A clock for the tests of every project, which goes on only when it is told to, or when something waits. Guardrails rule GR0028 does not let code read the time of the system.
- `Shared`: Where the time only has to be some time. It goes on a little each time it is read, so that no two times are the same.
- `CreateTimer`: Ends almost at once, however long the wait is

### Tests/EveryCaseTests.cs

- Covers every case of the files that LEDGER.csv has as Tested, which make no requests.

### Tests/GraphContractTests.Queries.cs

- `NodesQuery`: What a query should give, from plain lists. Ordered:    the order is known. Otherwise it is any that stays the same. HasRepeats: a node that was on one page can be on another, as the cursor does not say which have been returned
- `RandomGraphCount`: How many random graphs to query in each part
- `RandomNodes`: A node that is repeated in a zip changes whose turn it is
- `CheckAsync`: Backward, the first of several edges to a node is another one

### Tests/GraphContractTests.QueryBugs.cs

- One test for each bug found in queries. See src/Verification/BUGS.md.
- `Bug92TextIsComparedInTheOrderOfTheStore`: The first is U+FFEE and the second U+1F600, which .NET sorts the other way round
- `Bug97BothEndsOfAnEdgeCanBeOnDifferentPages`: Each page only knows of the nodes on it, so the node that has both edges comes again
- `Bug97OldCursorsAreForBothEnds`: They were the cursor of the edge, once the nodes at both of its ends had been returned
- `Bug100ThereIsOnlyANextPageIfItHasItems`: Both edges are to the same node, so there is nothing else
- `Bug102DeletedEdgeIsLeftOut`: As when an edge is deleted after its row was read from an index
- `CreateLikesAsync`: "a b>c" is node a, and nodes b and c with an edge from b to c. Each id is the name.

### Tests/GraphContractTests.cs

- What the graph promises, whichever store it uses. The numbers are those in src/Verification/BUGS.md.
- `_beforeWrite`: What to do when a write has read what it needs
- `_afterReads`: What to do after each of the next reads of these types. The requests that it makes are not counted.
- `_pageLimit`: The most rows that a query for one node returns
- `Bug71LongValuesWithTheSameBeginningAreToldApart`: Only the first 100 characters are in the key
- `Bug147CursorForTheOtherDirectionIsRefused`: It used to read on from the cursor, in the wrong direction
- `RowsAreReadHoweverManyPagesTheyAreOn`: Another row for it, as was left behind by bug 75
- `Bug72LongValueCanEndWithinACharacter`: The first 100 UTF-16 units end between the two that make the emoji
- `Bug73TextIsInTheOrderOfItsBytes`: UTF-16 puts the emoji first, but UTF-8, which DynamoDB uses, puts it last
- `Bug74EdgeOfABusyNodeCanBeUpdated`: Each edge has 3 properties, so there are more than the 1,000 that are read at a time
- `Bug75DeletedEdgeLeavesNothing`: By someone who has not seen the update
- `Bug75DeletedNodeLeavesNothing`: The schema has changed since
- `Bug85ConcurrentEdgeUpdatesLeaveOneOfThem`: Both read the edge's properties before either writes
- `Bug86NodeWithEdgesCannotBeDeleted`: With its edges, it can be
- `DeleteAsync`: Unless asked not to check that node
- `Bug87DeletedNodeIsLeftOut`: As when a node is deleted after its property was read from the index
- `Bug149EdgeThatWasNotThereIsNotChanged`: The edge is created after the call has found that it is not there, and before the call writes
- `Bug150NodeIsNotFoundByAValueThatItDoesNotHave`: The node is found by its old name, then has another, and then has the old one again. Its row is there both times.
- `ChangedEdgesAreNoticed`: Based on a and c as they were before that edge
- `ChangedEdgesAreNoticed`: An edge must have both its nodes
- `RandomChangesGiveTheSameGraphAsAModel`: And the current rows are exactly those that the entities need
- `RunAsync`: Each in its own scope, as the cache lasts for a scope
- `CurrentRowsAsync`: The predicates stored for a node, without the history of its edges
- `SortableDate`: As SortableInt64String, for a recent date
- `CursorOf`: The cursor that a node has when it is read by its id

### Tests/LaggingGraphTests.cs

- What queries find when the index is out of date, as it can be on DynamoDB. The specification is src/Verification/tla/IndexedReads.tla, and the numbers are those in src/Verification/BUGS.md.
- `Bug131NodeIsNotReturnedTwice`: The new row has reached the index, and the old one has not yet gone
- `RowThatIsStillInTheTableIsUsed`: Which happens for values that an earlier version of the library stored differently, as in bug 82
- `RowThatIsStillInTheTableIsNotUsedIfTheNodeHasChanged`: It changes after its row is read, which was when it still had it
- `RandomGraphsAreReadCorrectly`: Whatever the index has, a consistent query only returns what is in the table, and misses only recent changes
- `OldRowsStore`: Queries of the index find the rows as they were, together with those that there are now
