# Formal verification

Verifying GraphlessDB with [Dafny](https://dafny.org), starting
with the item locking protocol behind DynamoDB transactions
(`AmazonDynamoDBWithTransactions` and `VersionedItemStore`).

Run `utils/run-verification.sh`. It needs `z3` on the `PATH`; Dafny itself is
restored as a local .NET tool.

The eleven files named `…Decision.dfy` are shipped code. The script generates
`GraphlessDB.Verified/Generated/Decisions.g.cs` from them, which the library calls.
The generated file is committed, so building needs neither Dafny nor `z3`. CI fails
if it is out of date.

| File | Contents |
| --- | --- |
| [`PLAN.md`](PLAN.md) | The plan for verifying the rest of GraphlessDB, then specifying it in TLA+ |
| [`BUGS.md`](BUGS.md) | Every bug found by this process, and whether it has been fixed |
| [`LEDGER.csv`](LEDGER.csv) | How each source file is verified, checked by `utils/check-ledger.py` |
| `BASELINE.json` | The least there may be: the group of each file, and how many proofs, scenarios, recorded runs and tests. `utils/check-ledger.py --tighten` raises it, and nothing lowers it |
| `FAULTS.csv` | How many deliberate faults were put in each file by `utils/run-faults.py`, and whether the tests noticed |
| `TextDecision.dfy` | How text, keys and numbers are compared and written, and which partition a node is in. The shipped C# is generated from this |
| `LockDecision.dfy` | What to write when releasing a lock. The shipped C# is generated from this |
| `ReadDecision.dfy` | What a committed read returns. The shipped C# is generated from this |
| `RequestDecision.dfy` | What a transaction holds an item for, and which requests it refuses. The shipped C# is generated from this |
| `Requests.dfy` | Proof that an item has at most one write, in any order of requests |
| `ExpressionDecision.dfy` | How conditions and updates are changed for a locked item. The shipped C# is generated from this |
| `Expressions.dfy` | Proof that a missing item looks missing, and that nothing else in the expression changes |
| `Transactions.dfy` | Any number of transactions, items and processes, with the theorem that each is all or nothing |
| `TransactionExamples.dfy` | How a commit lost a write, and why each safeguard is needed |
| `StoreDecision.dfy` | What a write does to an item, what is on a page, when to ask DynamoDB for more, and how long to wait if it is busy. The shipped C# is generated from this |
| `StoreContract.dfy` | What every store promises: writes are all or nothing, and paging returns each item once. Also that retries end |
| `Cache.dfy` | Proof that a scope with the cache never goes back in time, even if DynamoDB lags, and why each safeguard is needed |
| `GraphDecision.dfy` | What to write for a node, which property rows change, where a page starts, and how many edges a node can have. The shipped C# is generated from this |
| `Graph.dfy` | Any number of concurrent puts, with the theorem that the graph stays consistent |
| `GraphPages.dfy` | Proof that pages made from several queries give each result once, in order |
| `KeyText.dfy` | Proof that ids and predicates read back as written, and of how text is sorted |
| `Numbers.dfy` | Proof that numbers stored as text sort in order |
| `QueryDecision.dfy` | When a page is full, where to go on from a cursor, what a filter's comparisons mean, and when a mutation gives up. The shipped C# is generated from this |
| `Queries.dfy` | What each kind of query means, with the theorem that its pages have exactly those items |
| `TransactionDecision.dfy` | What to do with a transaction in each state, and with an item given its lock. The shipped C# is generated from this |
| `TransactionDecisions.dfy` | Proof that outcomes are kept, clearing up is safe, and a transaction sees its own writes |
| `ProjectionDecision.dfy` | Which attributes a projection selects. The shipped C# is generated from this |
| `Projections.dfy` | Proof that it selects what the paths name, and nothing else |
| `CollectionDecision.dfy` | Which edges a tree accepts, and when a batch is full. The shipped C# is generated from this |
| `Trees.dfy` | Proof that trees stay trees, that walks end and visit each node once, and that batches lose nothing |
| `tla/Transactions.tla` | What clients, housekeeping and DynamoDB can do to each other, one request at a time, and what each caller is told or reads |
| `tla/TraceTransactions.tla` | Whether recorded runs of the C# are ones that `Transactions.tla` allows |
| `tla/TraceScopeCache.tla`, `tla/TraceEvents.tla` | The same for the cache and `ScopeCache.tla`, and for the event processors and `Events.tla` |
| `tla/TraceStoreCalls.tla`, `tla/TraceKeySchemas.tla` | The same for the stores and the integrity checker, and for the lookup of keys |
| `tla/Progress.tla` | Whether large writes to the same items can block each other for ever |
| `tla/ScopeCache.tla` | What a scope sees through the cache when DynamoDB lags |
| `tla/IndexedReads.tla` | What a query finds when the index is out of date |
| `tla/Events.tla` | Whether the in-memory and file stores handle events in order, without losing any |
| `tla/StoreCalls.tla` | The requests that a store makes for a page, a batch or a write, and to clear the table, while DynamoDB is busy or lags |
| `tla/GraphCalls.tla` | The requests that the graph makes for a put, a page of nodes or edges, a read or a clear, while others change the same nodes and edges |
| `tla/TraceGraphCalls.tla` | Whether recorded runs of the C# are ones that `GraphCalls.tla` allows |
| `tla/QueryCalls.tla` | The requests that a query of any shape makes, while others change the graph, and what its pages then have |
| `tla/Retries.tla` | Which errors are tried again, how long it waits first, and when it gives up |
| `tla/TraceQueryCalls.tla`, `tla/TraceRetries.tla` | Whether recorded runs of the C# are ones that those two allow |
| `tla/KeySchemas.tla` | Whether the keys of a table are asked for only once, by calls at the same time |
| `tla/*.cfg` | The scenarios that TLC checks, and what to expect of each |
| `Reads.dfy` | Proof that it is the committed value at the instant of the read |
| `LockRelease.dfy` | Properties of that decision, and the logic it replaced |
| `Protocol.dfy` | One item, one transaction and any number of concurrent processes, with the safety theorem |
| `Counterexamples.dfy` | Schedules that broke the original design, and why each part of the fix is needed |
| `ReleaseDecisions.csv` | Generated from `LockRelease.dfy`, and used by `LockReleaseConformanceTests` to check the C# that calls the decision |

Run `utils/run-tla.sh` to check the TLA+ specifications, which takes several minutes. It needs Java, and downloads TLC the first time.
After changing the algorithm in `Transactions.tla`, run it with `--translate`.

Run `utils/run-traces.sh` to record 2,400 runs of the C# and check them against every specification except `Progress.tla` and `IndexedReads.tla`, which takes a few minutes. It also needs .NET. If it says that a run is not
allowed, either the C# or the specification is wrong. Give it a directory to keep the recordings in, and look at the line it names.

Run `utils/run-faults.py --record FILE…` after changing a tested or modelled file, or its tests. `--group Modelled` does all of a group. It puts faults on every branch, and lists any that no test notices.

## Results

The original design was not correct: three schedules corrupted data. It has been
replaced by one that `FixedIsCorrect` proves safe, for any interleaving, any
number of processes, and crashes at any point. An item changes only under its
lock, ends with the committed value or exactly its original one, and is never left
locked by a finished transaction.

`LockProtocolTests` replays those schedules against the C#. [`BUGS.md`](BUGS.md)
describes each bug and the fix.

Committed reads were not correct either. `CommittedReadIsCorrect` proves the replacement:
each item is returned as it was committed at the instant it was read, so items read
together in one `TransactGetItems` are consistent with each other. `ReadProtocolTests`
checks the C#, including with the transaction finishing at every point in the read.

Whole transactions were not correct: a commit could leave out some of the writes. `FixedIsCorrect` in
`Transactions.dfy` proves that the replacement is all or nothing and leaves no locks behind.
`WholeTransactionTests` checks the C# in memory and on DynamoDB Local, and `RandomTransactionTests`
runs it in random interleavings.

The four stores did not behave alike. `StoreContract.dfy` states what all of them promise, and `StoreContractTests`
runs the same tests on each. `StoreComparison` makes the same random requests to two stores and compares the responses.

The graph could be left inconsistent by concurrent updates and by deletes, and some pages were wrong. `Graph.dfy` and
`GraphPages.dfy` prove the replacements. `GraphContractTests` runs the same tests on every store, including random
changes compared with a simple graph in memory.

Almost one in five random queries gave a wrong answer, or none. `PagesGiveWhatBelongs` in `Queries.dfy` proves the replacement:
whatever the size of the pages, together they have exactly the items that the query means. `GraphContractTests` compares random
queries with plain lists on every store.

Queries are trees, and `Trees.dfy` proves that they stay trees as they are built. The code generator is not proved.
`GeneratedCodeTests` compiles what it generates, checks it against the schema, and compares all of its text with `GeneratedCode.txt`.

## What is and is not covered

The decisions that ship are the ones proved. The C# that converts to and from the release
decision is tested for every input. The rest is a model, not the C#. The order of steps
in `Protocol.dfy` was transcribed by hand, and is supported only by the replayed schedules.

`Protocol.dfy` covers a single item in detail. `Transactions.dfy` covers all of them together, with less
detail on each. Neither covers uncommitted reads. They prove that a lone process can finish a decided
transaction, but not that contending processes always make progress. The TLA+ specifications cover that, for a few clients.

They are models too, transcribed by hand. All except `Progress.tla` and `IndexedReads.tla` are compared with recorded runs of the C#, which shows that they allow what
the C# did in those runs, not in every run. They ran on an in-memory imitation of DynamoDB, and nothing has run on AWS. TLC searches every interleaving of a small number of clients, so it finds faults but does
not prove that there are none with more.

`Expressions.dfy` proves how the text of an expression is changed. What DynamoDB then makes of
the text is assumed, and tested against DynamoDB Local. How requests and backups are stored is
tested, not proved.

`StoreContract.dfy` covers a write to one store at a time. The partition index in DynamoDB lags
behind the items. `IndexedReads.tla` covers what a consistent query then finds, for one node and one page. "Known limits while DynamoDB
catches up" in `BUGS.md` says what can be missed. To test code against a store that lags, set
`InMemoryRDFTripleStoreOptions.WritesBehind` with `AddInMemoryRDFTripleStoreOptions`.

`Graph.dfy` assumes that a caller has read the version of the node it updates, that ids are not used again, and that each
write to an edge has a different random stamp. `KeyText.dfy` and `Numbers.dfy` are models of the C#, which is
compared with them on random values.

`ValuePropertyTests` and `AttributeValuePropertyTests` state rules for keys and stored values, and CsCheck looks for values that break them. The values
are different each time, so a failure may be older than the change that shows it. CsCheck reduces the values to simpler ones, and prints a seed. To try the same
values again, set `CsCheck_Seed` to it. To look for longer, set `CsCheck_Time` to the seconds that each rule may take.

Deliberate faults are one small change at a time, such as a condition that is always true, a statement left out or a different number. That tests notice all of them does not
mean that they would notice every bug. For a Modelled file any test in the solution may be the one that notices, not only the recorded runs. The generated C#
is protected by `run-verification.sh --check`, not by the tests.

`Queries.dfy` is a model of the C# engine, apart from the decisions. It assumes that the graph does not change between pages. `QueryCalls.tla` covers what happens if it does,
for small graphs.
