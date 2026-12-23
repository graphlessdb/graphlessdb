# Formal verification

Verifying GraphlessDB with [Dafny](https://dafny.org), starting
with the item locking protocol behind DynamoDB transactions
(`AmazonDynamoDBWithTransactions` and `VersionedItemStore`).

Run `utils/run-verification.sh`. It needs `z3` on the `PATH`; Dafny itself is
restored as a local .NET tool.

The five files named `…Decision.dfy` are shipped code. The script generates
`GraphlessDB.Verified/Generated/Decisions.g.cs` from them, which the library calls.
The generated file is committed, so building needs neither Dafny nor `z3`. CI fails
if it is out of date.

| File | Contents |
| --- | --- |
| [`PLAN.md`](PLAN.md) | The plan for verifying the rest of GraphlessDB, then specifying it in TLA+ |
| [`BUGS.md`](BUGS.md) | Every bug found by this process, and whether it has been fixed |
| [`LEDGER.csv`](LEDGER.csv) | How each source file is verified, checked by `utils/check-ledger.py` |
| `LockDecision.dfy` | What to write when releasing a lock. The shipped C# is generated from this |
| `ReadDecision.dfy` | What a committed read returns. The shipped C# is generated from this |
| `RequestDecision.dfy` | What a transaction holds an item for, and which requests it refuses. The shipped C# is generated from this |
| `Requests.dfy` | Proof that an item has at most one write, in any order of requests |
| `ExpressionDecision.dfy` | How conditions and updates are changed for a locked item. The shipped C# is generated from this |
| `Expressions.dfy` | Proof that a missing item looks missing, and that nothing else in the expression changes |
| `Transactions.dfy` | Any number of transactions, items and processes, with the theorem that each is all or nothing |
| `TransactionExamples.dfy` | How a commit lost a write, and why each safeguard is needed |
| `StoreDecision.dfy` | What a write does to an item, what is on a page, and when to ask DynamoDB for more. The shipped C# is generated from this |
| `StoreContract.dfy` | What every store promises: writes are all or nothing, and paging returns each item once |
| `Cache.dfy` | Proof that the cache never hides a finished write, and why each safeguard is needed |
| `Reads.dfy` | Proof that it is the committed value at the instant of the read |
| `LockRelease.dfy` | Properties of that decision, and the logic it replaced |
| `Protocol.dfy` | One item, one transaction and any number of concurrent processes, with the safety theorem |
| `Counterexamples.dfy` | Schedules that broke the original design, and why each part of the fix is needed |
| `ReleaseDecisions.csv` | Generated from `LockRelease.dfy`, and used by `LockReleaseConformanceTests` to check the C# that calls the decision |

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

## What is and is not covered

The decisions that ship are the ones proved. The C# that converts to and from the release
decision is tested for every input. The rest is a model, not the C#. The order of steps
in `Protocol.dfy` was transcribed by hand, and is supported only by the replayed schedules.

`Protocol.dfy` covers a single item in detail. `Transactions.dfy` covers all of them together, with less
detail on each. Neither covers uncommitted reads. They prove that a lone process can finish a decided
transaction, but not that contending processes always make progress.

`Expressions.dfy` proves how the text of an expression is changed. What DynamoDB then makes of
the text is assumed, and tested against DynamoDB Local. How requests and backups are stored is
tested, not proved.

`StoreContract.dfy` covers a write to one store at a time. How long the partition index in DynamoDB lags
behind the items is not covered: queries that use it can be out of date.
