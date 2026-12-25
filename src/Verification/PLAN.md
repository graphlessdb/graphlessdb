# Plan: verify all of GraphlessDB

Goal 1 is to formally verify the whole of GraphlessDB with Dafny. Goal 2, which
follows it, is to specify the distributed design in TLA+.

## What 100% means

No tool can prove literally everything: Dafny cannot check `async` C#, the AWS SDK,
the .NET runtime or DynamoDB itself. So 100% means that **every line of the library
is in exactly one of these groups, and none is unclassified**:

| Group | Meaning | Evidence |
| --- | --- | --- |
| **Proved** | Logic written in Dafny, with the C# generated from it | Machine-checked proof of the code that ships |
| **Modelled** | The order of I/O calls, in any of the TLA+ specifications | The specification is checked, plus recorded runs of the C# are checked against that same specification |
| **Tested** | Code that makes no requests, such as conversions between formats, keys and counters. Any real decision has moved to Dafny | A test of every case, named in the ledger. This is not proof |
| **Trusted** | Wiring, data types, SDK calls, and the assumptions below | Listed by name, kept free of decisions, tested |

Every file that is not Trusted also has faults put in it on purpose, on every branch, by `utils/run-faults.py`. Tests must notice each of them: for
a Tested file, those that the ledger names. `FAULTS.csv` has the totals, and which version of the file they are for. The few faults that change nothing are in
`utils/faults/harmless.csv`, with the reason. `BASELINE.json` makes sure that none of this gets weaker.

**2026-12-25:** 4,707 faults were tried in the 91 Tested and 49 Modelled files. 4,656 are caught, 51 are harmless and none are missed. For the Modelled files this
found bug 153, and checks that could never change a result, which were removed. The one Proved file is generated, so `utils/run-verification.sh --check`
refuses any change to it. That was shown with a fault in each of its 11 modules. The tests alone do not protect it: they notice 839 of 2,369 faults, and the others were
not looked at one by one.

The target is for no branching logic to be in the trusted group. A build check
enforces it, and that a tested file makes no requests and names a test that exists, using `LEDGER.csv`, which assigns each source file to a group. Files not
yet dealt with are marked `Todo`, with the phase that will do so.

What stays assumed, however far we go: Dafny, its C# compiler and Z3, the .NET
runtime, the AWS SDK, and DynamoDB behaving as documented.

## Approach

Until now the proofs have been about a hand-written copy of the C#. That does not
scale to 100%, because every copy can drift. Instead:

1. Move decisions out of `async` methods into pure functions: given what was read,
   say what to do next.
2. Write those functions in Dafny, prove them, and generate the C#.
3. Leave a thin `async` shell that performs the calls and makes no decisions.

A trial of step 2 worked: a paging function proved in Dafny 4.11 was generated as C#
and called from a net10.0 app, at about 0.03 microseconds a call.

### Starting point

About 20,700 lines of code, without comments, blank lines and tests:

| Kind of file | Lines | Becomes |
| --- | --- | --- |
| Contains `await` | 11,300 | Split: decisions proved, order of calls modelled, shell trusted |
| Logic, no `await` | 6,100 | Proved |
| No branches | 3,300 | Mostly trusted |

Before Phase 0, one design was proved (locking of a single item), and no shipped C#
was generated. `utils/check-ledger.py` prints the current totals.

## Questions for the owner

These need a change to stored data or the public API, so nothing was changed.

1. **Deleted edges:** the `hadOut` row of a deleted edge has the ids of its two nodes the other way round from `out`, `in` and `hadIn`. Nothing in the
   library reads these rows. Should new rows be written the right way round, although those already stored would differ?
2. **Values as text:** `GraphSerializationService` writes some types, such as `DateTimeOffset`, `uint` and `byte`, with `ToString()`. That depends on the
   computer's language settings and does not sort in order. Found by reading, not reproduced. Should they be written as sortable text, or refused?
3. **Making connections from lists:** `ConnectionExtensions.FromCursor*` and `ToCursor*` say that there is no other page even when there is, and
   `GetPagedConnection` includes the item that it should start after. Nothing in the library uses them, and existing tests expect it. Change or remove them?
4. **Sorting edge keys:** `EdgeKey.CompareTo(null)` is -1, so that null sorts last. .NET expects null first. An existing test expects -1. Change it?
5. **Cancelled mutations:** `MutateAsync` with a token that is already cancelled throws `GraphlessDBOperationException`, where .NET code would expect
   `OperationCanceledException`. An existing test expects it. If it is cancelled after an error, it throws that error. Change it?

## Goal 1: Dafny

Each phase ends with its proofs passing, the C# replaced or tied to its model, all
tests passing, `BUGS.md` and the ledger updated, and no unexplained assumption.
Sizes are relative to the locking work already done, which is 1.

### Phase 0: Foundations (size 1)

- Add a `GraphlessDB.Verified` project for the generated C#, and conversions between
  Dafny and .NET types. Check trimming, since the libraries are marked trimmable.
- Port the lock release decision to it, as the first proved code to ship.
- Create the ledger and its check.
- Run the integration tests against DynamoDB Local, to test the assumptions about
  DynamoDB. They have never run.
- Run the build, tests and proofs in CI. The repository has no workflows today.
- Find the cause of the occasional `CanFetchNodesUsingCursorAsync` failure.

**Status, 2026-12-23:** done except for a first run of the CI workflow on GitHub.

- Generated C# works in the library. It trims without warnings, and a lock release
  decision takes about 18 nanoseconds. **Result: go.**
- The failing test was a real bug in the file store (bug 9 in `BUGS.md`).
- The integration tests pass against DynamoDB Local. They led to bugs 11 to 13.

**Go or no-go:** if generated C# proves unworkable, fall back to models with
randomised comparison tests. That is weaker evidence, and would not be 100%.

### Phase 1: Transaction reads (size 1)

**Done 2026-12-23**, apart from the C# around the decision, which is tested rather than
proved, as for lock release. `Reads.dfy` proves that a committed read returns the value that
was committed at the instant the item was read. It found bugs 21 to 30 in `BUGS.md`.

- Prove: a committed read returns the last committed value, never an uncommitted or
  rolled back one, and each result belongs to the key requested.
- Code: `CommittedIsolatedGetItemService`, `UnCommittedIsolatedGetItemService`,
  `DefaultItemImageStore`.

### Phase 2: Whole transactions (size 3)

**Status, 2026-12-23:** the design is proved, and the 17 bugs found are fixed (31 to 47 in `BUGS.md`,
and 14).

- `Transactions.dfy` proves that transactions are all or nothing, for any number of them, of items
  and of processes, with crashes, quick transactions and housekeeping.
- What an item is held for, and how conditions and updates are rewritten, are proved code that ships.
- **Not proved:** that stored records read back as they were written. It is tested, in both directions, so those files are `Tested`.
- Recorded runs of the C# were first compared with the model in T4 below. The files that make the requests are `Modelled` since then.
- The code under them, in `DynamoDB/`, was dealt with on 2026-12-24, and bugs 140 and 141 fixed. The three files that convert values and
  requests are `Tested`. How long to wait for a busy table, and when to give up, are proved code that ships.
- **Not done:** `AmazonDynamoDBClientExtensions`, `AmazonDynamoDBKeyService` and `TableSchemaService` stay `Todo`. They wait for requests that
  are not in `Transactions.tla`, so they fit no group.

- Prove: all or nothing across any number of items and requests, including quick
  transactions, batching, conflicts between transactions, and housekeeping.
- Prove: request expressions are parsed correctly, and stored records read back as
  they were written.
- Code: `AmazonDynamoDBWithTransactions`, `VersionedItemStore`, `DefaultTransactionStore`,
  `RequestService`, `AttributeValueConverter`.

### Phase 3: Storage contract (size 2)

**Status, 2026-12-23:** the contract is proved, and the bugs found are fixed (20 and 48 to 64 in `BUGS.md`).

- `StoreContract.dfy` proves that writes are all or nothing, that reading every page returns each item
  exactly once even if others change meanwhile, and that a page from DynamoDB is exact however it is divided.
- What a write does, what is on a page and when to read on are proved code that ships, in the in-memory and
  DynamoDB stores. The file store uses the in-memory one.
- `Cache.dfy` proves that once a write has finished, the cache returns nothing older for its items. Since T3 it allows for reads that lag.
- **Not done:** the C# around the decisions is tested, not proved, and so is that cached queries do not go back
  in time. DynamoDB applies its writes itself, so that it does so as `StoreDecision.dfy` says is tested against
  DynamoDB Local. So the files stay `Todo` in the ledger, apart from those below.
- **2026-12-24:** bugs 142 to 144 are fixed. The four files that only convert requests, items and predicates are `Tested`.
- The in-memory table, the registration of its services, the consumed capacity and the keys are `Tested` too. They make no requests, and
  `EveryCaseTests` and the `Bug144` tests cover every case. That the parts of a key are compared in order is still decided in C#.
- `StoreTraceTests` records the cache, and the events of the in-memory and file stores, for `ScopeCache.tla` and `Events.tla`. Each line is one
  step of the specification. 400 runs for each seed are allowed, and all of 30 deliberate faults in the C# are caught, 20 of them by TLC and the
  others by the tests that record. The six files are `Modelled`.
- **Limits of those recordings:** one item, or one node, with up to 3 calls at once. Calls to the cache go on one at a time, so two threads are never
  inside it together. Queries by partition are made but not checked, as DynamoDB cannot read their index consistently.
- `StoreCallTraceTests` records the three stores, the integrity checker and the lookup of a table's keys, for the new `StoreCalls.tla` and
  `KeySchemas.tla`. 480 runs for each seed are allowed. 39 deliberate faults in the C# were tried, and all are caught: 32 by TLC, and 7 by the
  tests that record. These eight files are `Modelled` as well, including the last three of Phase 2.
- Writing `StoreCalls.tla` found bugs 145 and 146, in the integrity checker. How many edges a node can have is now decided in `GraphDecision.dfy`.
- **Limits of those recordings:**
  - DynamoDB is imitated. DynamoDB Local is used only by the tests of the store, and not for the integrity checker.
  - The in-memory and file stores make no requests, so a recording has only when each call begins and ends. TLC looks for a moment between them
    at which it could have been done.
  - A transaction is one request here, as `Transactions.tla` describes it. Changes to the version of a node's edges are left out.
  - The integrity checker reads a page at a time, so it can report rows that are written while it reads. Only its requests are modelled, not
    what it makes of the rows, which its unit tests cover. `ClearAllDataAsync` ends only once nothing else is writing.
  - `RunHouseKeepingAsync`, the consumed capacity and errors other than being busy are tested, but not recorded.
- Nothing in this phase is left as `Todo`.

- Write one specification of `IRDFTripleStore`, and show that the in-memory, file,
  DynamoDB and cached stores all meet it. The cache's staleness is part of it.
- The in-memory store becomes proved code. The others run the same contract tests.

### Phase 4: Graph (size 3)

**Status, 2026-12-23:** the design is proved, and the 25 bugs found are fixed (65 to 89 in `BUGS.md`).

- `Graph.dfy` proves that any number of puts at once keep nodes, edges and properties consistent, that no edge is left
  without its nodes unless the caller asks for no check, and that a put based on an old version is refused.
- `GraphPages.dfy` proves that paging returns each result once and in order, however many queries make up a page.
- `KeyText.dfy` proves that ids and predicates read back as written, and `Numbers.dfy` that numbers sort in order as text.
- What to write for a node, which rows change, and where a page starts and ends are proved code that ships.
- **Assumed:** a caller has read the node it updates, ids are not used again, and random 62-bit stamps never repeat.
- **2026-12-24:** the 33 files that make no requests are `Tested`. How text, keys and numbers are written and compared, which partition a node is in,
  which page arguments go together and which properties have rows are now proved code that ships (`TextDecision.dfy` and `GraphDecision.dfy`).
- **Not proved:** the text that the C# writes, and reading cursors back, which is left to the JSON serializer. How .NET writes a number is assumed.
- **2026-12-24, requests:** `GraphCallTraceTests` records the graph for the new `GraphCalls.tla`: puts of several nodes and edges, pages of every kind of
  query of nodes and edges, reads and clears, with up to 3 calls at once and an index that lags. 80 runs for each seed are allowed. The three files that make requests are `Modelled`.
  - Writing the specification found bugs 149 and 150. Before the first was fixed, it rejected all of the 80 recorded runs that it was tried on.
  - Which kind of put it is, what to do about a missing stamp, which rows are still those of a node, and when all rows of an edge have been read are now proved code that ships.
  - 337 faults in the C# were tried. All are caught but 4 that change nothing. `EveryRequestTests` checks exactly which requests each call makes.
  - TLC rejects recordings of all of 8 versions of the C# that make the wrong requests, or make them in the wrong order, such as reading an edge's rows before its stamp.
- **Limits of those recordings:**
  - The store is an imitation that answers each request at once, and can answer reads that are not consistent, and all queries of an index, with old rows. How a store
    divides requests, and is busy, is in `StoreCalls.tla`.
  - TLC checks the design itself for 2 callers, with 2 nodes and 1 edge. That rows are asked for 1,000 at a time is only in the recordings.
  - How rows are made from nodes and edges, the text of cursors, and which exception is thrown if a put has several mistakes, are tested, but not in the specification.
- Nothing in this phase is left as `Todo`.

- Prove: a write keeps nodes, edges, properties and version counters consistent; no
  edge is left without its nodes; and a stale version is always rejected.
- Prove: paging returns each result exactly once, in order, in both directions.
- Prove: ids, predicates and cursors read back as they were written.
- Code: `RDFTripleGraphQueryService`, `RDFTripleFactory`,
  `RowPages`, and the predicate, key and cursor types.

### Phase 5: Queries (size 3)

**Status, 2026-12-23:** the design is proved, and the 19 bugs found are fixed (90 to 108 in `BUGS.md`).

- `Queries.dfy` says which items each kind of query has, from plain lists, and proves that reading them in pages of any size
  gives exactly those, for queries nested to any depth. Pages end, and one that is said to have a next page does.
- Where nothing is repeated, it also proves that the pages have the same items in the same order as reading everything at once.
- One engine that follows the proof replaces the 38 files that ran queries. When a page is full, where to go on from a
  cursor, whose turn it is in a zip, and what comparisons mean are proved code that ships.
- **Assumed:** the graph does not change between pages.
- **2026-12-24:** the 12 files that make no requests are `Tested`: how queries are built, changed and looked up, and the filters.
- **Not proved:** in those files, only what comparisons mean is proved. The rest is tested for every kind of query, result and filter.
- **2026-12-24:** the 17 files that make requests are `Modelled`. `tla/QueryCalls.tla` describes which requests a query of any shape makes, and in what
  order, while others change the graph. TLC checks that an item that was there all along is given, that none is given twice, and that a page says rightly
  whether there is more. The first request is only made when the query needs it. 80 recorded runs for each seed go through every one of these files.
- **Limits of that:** TLC checks one query at a time, on a graph of 6 nodes and edges, with 2 changes. The specification says which requests are made for a
  filter, but not what the filter means, which `Queries.dfy` and the tests cover.

- Define what each query means on a plain in-memory graph, then prove that each
  executor and filter returns the same result.
- Code: the executors, `GraphNodeFilterService`, `GraphEdgeFilterService`,
  `GraphQueryExecutionService`.

### Phase 6: The rest (size 1)

**Status, 2026-12-24:** the helpers are proved and the generator's output is checked. The 13 bugs found are fixed (109 to 121 in
`BUGS.md`), and so are 151 and 152. The ledger is closed: no file is `Todo`, and none that is `Trusted` has logic.

- `Trees.dfy` proves that adding nodes, edges and whole trees leaves a tree with one root, that an edge is refused only if it has to
  be, that walks and searches are exact and end, that giving nodes new keys changes nothing else, and that batches lose nothing.
- Which edges a tree accepts, and when a batch is full, are proved code that ships.
- `GeneratedCodeTests` compiles the generated code for every kind of entity and property, and checks each class and method in it.
- **2026-12-24:** the 20 files that make no requests are `Tested`. The whole text of the generated code is compared with `GeneratedCode.txt`, so
  no change to it goes unseen, and every kind of invalid schema has a test.
- **Not proved:** how a schema is read, what code is generated from it, and when lists, dictionaries and graphs are equal. The generator runs inside the
  compiler and does not use the proved code.
- **2026-12-24:** `Retry` and `GraphDBExtensions` are `Modelled`. `tla/Retries.tla` says which errors are tried again, how long it waits, and when it gives
  up. When a mutation gives up is proved code that ships, `NextMutationStep`.

- Prove the collection and tree helpers in `GraphlessDB.Core`.
- `GraphlessDB.Analyzers` generates code at build time. Proving a Roslyn generator is
  not practical, so check its output for each entity type instead.
- Close the ledger: nothing unclassified, no branching logic in the trusted group.

## Why files stay Tested or Trusted

**2026-12-24:** every `Tested` file was read again, to see whether it could be `Proved` or `Modelled`. A `Proved` file is generated from Dafny and a
`Modelled` file makes requests, so a file that is written by hand and makes no requests can only move if all of it can be written in Dafny. None could
be, for these reasons. The review found bugs 151 and 152.

| Files | Why they stay Tested |
| --- | --- |
| `Utf8Text`, `GraphPartitionService`, `RDFTripleFactory`, `SortableNumber`, `ConnectionArguments`, `ConnectionExtensions`, `EdgeKey`, `HasBlob`, `HasInEdge`, `HasInEdgeProp`, `HasOutEdge`, `HasOutEdgeProp`, `HasProp`, `HasType`, `DateTimeFilterExtensions`, `StringFilterExtensions`, `ItemProjection`, `LockedExpression`, `VerifiedTransactions`, `InMemoryRDFTripleStoreTable`, `RDFTripleKey`, `RDFTripleKeyWithPartition`, `ImmutableTreeExtensions`, `EnumerableExtensions` | Their decisions already are proved code that they call. What is left converts .NET values for it, and builds the result |
| `HadInEdge`, `HadOutEdge`, `GlobalId`, `MutationId`, `VersionedNodeKey`, `Predicate`, `CursorExtensions`, `EntityExtensions`, `NodeExtensions`, `RelayEdgeExtensions`, `ConnectionArgumentsExtensions` | They put together, split or copy keys and values, and refuse those that are missing or empty. What may be in a key is proved in `TextDecision` |
| `SortableDecimalString`, `SortableDoubleString`, `SortableInt16String`, `SortableInt32String`, `SortableInt64String`, `SortableSingleString`, `GraphSerializationService`, `GraphEntitySerializationService`, `GraphCursorSerializationService` | They depend on how .NET writes numbers, dates and JSON, which Dafny cannot see. How numbers sort is proved, and `SortableNumber` calls it |
| `RequestRecord`, `RequestRecordSerializer`, `AttributeValueConverter`, `ImmutableAttributeValue`, `AmazonDynamoDBRequestExtensions`, `BatchWriteItemRequestExtensions`, `CancellationReasonExtensions`, `AttributeValueFactory`, `AmazonDynamoDBRDFTripleItemService`, `WellFormedExtensions`, `WriteRDFTriplesRequestExtensions` | They copy each field between the types of the AWS SDK and the library's own, or check that text is valid and not missing. A proof would need a copy of the SDK's types, and could not check that the copy is right |
| `Transaction`, `TransactionAssertionException` | One check that an id is not empty, and the text of an error |
| `FluentGraphQuery`, `GraphQueryExtensions`, `GraphQueryItemExtensions`, `GraphResultExtensions`, `GraphExecutionContextExtensions`, `NodeConnectionResultExtensions`, `PageInfoExtensions`, `QueryStart` | They build queries, or find a part of a query or of its result by its .NET type. What a query means is proved in `Queries.dfy` |
| `EnumFilter`, `EnumFilterExtensions`, `IdFilterExtensions`, `ValueFilterItemExtensions` | They look for equal values, or find a property by its name with reflection. Comparisons that sort are proved |
| `ImmutableDictionarySequence`, `ImmutableListExtensions`, `ImmutableListSequence`, `ImmutableListSequenceExtensions`, `ImmutableEdgeList`, `ImmutableNodeList`, `ImmutableGraphExtensions`, `ImmutableStructuralEqualityComparer` | Lists and dictionaries that are equal if what they hold is, which is up to the `Equals` of any .NET type |
| `GeneratorLogging`, `GraphSchemaExtensions`, `GraphSchemaParser`, `GraphlessDBSchemaIncrementalSourceGenerator`, and the copies of the collections in `GraphlessDB.Analyzers` | They run inside the compiler, which cannot load the proved code. The whole of what they generate is compared with a file |
| `FileBasedRDFTripleStoreConsumedCapacity`, `InMemoryRDFTripleStoreConsumedCapacity`, `ServiceCollectionExtensions` (3 files) | Counters that are added up, and which services are registered |

Every `Trusted` file was read again too. Three had logic, `EnumFilter`, `PageInfoExtensions` and the `ServiceCollectionExtensions` of the file store. They are
`Tested` now, and `check-ledger.py` finds logic like theirs. The other 310 have none: they are data types, interfaces, exceptions, calls that
are only passed on, and the registration of services.

## Goal 2: TLA+

Dafny proves that the code is right for any size of input. TLA+ describes the whole
system and searches every interleaving of a small instance, which suits questions
that Dafny handles badly: many independent parties, failures, and whether something
eventually happens.

| Step | Specifies | Questions answered |
| --- | --- | --- |
| T1 | Transactions: several clients, items and housekeepers, with crashes | Are they isolated from each other? Does the model agree with Phase 2? |
| T2 | Progress | Do contending clients always finish, or can they keep rolling each other back? |
| T3 | Graph over DynamoDB: indexes that lag, the cache, stream events | What can a reader see, and when? |
| T4 | Checks on the real system | Do recorded C# runs match the specification? |

**Status, 2026-12-24:** all four are done, and the 18 bugs found are fixed (122 to 139 in `BUGS.md`).

- **T1:** `Transactions.tla` follows the C# one DynamoDB request at a time, with crashes, housekeeping, busy items and lost responses.
  It agrees with Phase 2 that transactions are all or nothing. It adds that callers are told what really happened.
- **T2:** `Progress.tla` shows that large writes could block each other for ever, and that locking in one order prevents it.
  Every call ends, and with housekeeping running no item stays locked.
- **T3:** what a reader can see, and when:
  - `ScopeCache.tla`: a scope with the cache never goes back in time, and sees its own writes, except in queries that use the index.
    `Cache.dfy` proves it for any number of calls.
  - `IndexedReads.tla`: a consistent query by type or property returns only nodes that match, as they are now, and none twice. It can miss
    recent changes, but finds everything once the index has caught up.
  - `Events.tla`: the in-memory and file stores handle events in order, and lose none.
  - Handling DynamoDB Streams is left out, because the library has no code for it.
- **T4:** `TraceTests` records the C# as clients write to the same items at once, with crashes, housekeeping, busy items and lost
  responses. TLC checks that `Transactions.tla` allows every request, and what each caller was told.
  - 1,440 runs were checked, with about 70,000 requests.
  - Of the first 240 it rejected 117. The C# was right each time, and the specification too simple: the C# reads
    items in several requests, remembers its own transaction, and tries again when items are busy. The specification now does too, and still passes.
  - It then rejected 1 of the 1,440, because of bug 133: a backup could be left behind for ever.
  - It rejects wrong runs: 238 of 240 recordings with one thing changed, where the other two were still possible, and all the deliberate faults
    in the C# that were tried, including bug 133.
- **T4, reads, creates and deletes:** the specification and the recordings now also have puts, deletes, condition checks, items that do not
  exist, reads in a transaction, and committed reads by clients that take no locks. A read must give the values as they were at one instant,
  which for a read in a transaction is when it commits.
  - `utils/run-traces.sh` now checks 480 runs in CI. 2,880 runs, with about 145,000 lines, were checked and all are allowed.
  - It rejected one of the first 480. The C# was right: an item can be created or deleted between the two attempts to lock it, and the
    specification did not have that.
  - It rejects 239 of 240 recordings with one thing changed, where the other was still possible. It also rejects deliberate faults in how the C#
    reads and releases items. Three faults had no effect on these runs: a second check covers one, one needs a write and a read of the
    same item in one transaction, and the last only affects conditions and returned values, where other tests catch it.
- **T4, the rest of the requests:** conditions that fail, with what the caller is told and the items it asked for; the old and new values that a
  write returns; batch reads, including keys that DynamoDB leaves out; uncommitted reads; transactions that read and write in several requests;
  and one that another process carries on with. No file under `DynamoDB.Transactions*` is `Todo` any more.
  - `utils/run-traces.sh` checks 1,280 runs of 16 kinds in CI. 6,400 runs from 5 seeds were checked, and all are allowed.
  - This found bugs 134 to 139. Before it, a request that changed nothing was allowed at any point in a run. Now it has to be one that is
    made at that point. That showed four places where the specification did not do what the C# does when another process changes the transaction
    that it is working on. The C# was right each time, and the specification now does the same.
  - It rejects all of 412 recordings with one thing changed.
  - 13 deliberate faults in the C# were tried, 5 of them bugs put back. The recordings reject 12. The other, saving a backup again for a request that has
    been done, is caught by the tests of bug 41.
- **Limits of T1 and T2:** TLC checks 1 to 3 clients, 1 or 2 items and 1 housekeeper. Each client makes one call, by one process. The largest
  scenario has 5 million states. With busy items as well it was run once and passed, but not since T4 made the specification more detailed.
- **Limits of T4:**
  - It runs against the in-memory DynamoDB that the tests use, and not AWS. Requests are made one at a time, in random orders, for 3 items and up
    to 3 clients.
  - Reads that ask for `ConsistentRead = false` are not modelled. They can give older values.
  - Several requests that the C# makes for one step are checked to be made at the right point, but not how many there are.
  - A client that tries again too often gives up in the C#. The specification has no limit.
  - A batch read at an isolation level is refused by `AmazonDynamoDBWithTransactions`, on purpose. The recordings make them with the service that
    it would use, `IIsolatedGetItemService`, which the library offers on its own.
  - The code around the requests, such as events, checks of arguments, and methods that only pass a request on, is tested but not recorded.
  - `IndexedReads.tla` and `Progress.tla` are not compared with recordings. The other specifications are.
- **Assumed:** a process that is still running is not mistaken for one that has crashed, for progress only.

- Total size 3. T1 and T2 come first, since they cover what the Dafny proof
  explicitly leaves out.
- TLC checks small instances exhaustively, so it finds design faults but is not a
  proof. The Dafny proofs carry the unbounded guarantee.
- TLC needs only Java and `tla2tools.jar`, which `utils/run-tla.sh` downloads. The version is pinned, and its checksum checked.

## Suspected bugs to confirm

Seen while planning, by reading only. Each needs a failing test before it goes in
`BUGS.md`.

None are left.

## Decisions

1. **Dependency:** the published packages now depend on `DafnyRuntime`, which
   generated C# needs. Decided 2026-12-23.
2. **Paging while data changes (Phase 4):** recommended guarantee: anything present
   throughout appears exactly once, and anything added or removed meanwhile may or
   may not appear.
3. **API changes:** may phases make breaking changes to the public API? Recommended:
   only to fix a bug, and listed in the commit.

## Risks

- **Proof upkeep:** changing proved code means changing its proof. Expect feature work
  in those areas to take longer.
- **Slow or unstable proofs:** keep lemmas small, and check with several solver seeds.
- **Performance:** generated code uses its own collections and integers. Benchmark
  queries and filters before replacing them.
- **Specifications can be wrong:** a proof only shows that the code meets its
  specification. The owner should review each one before it is proved.
