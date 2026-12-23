# Formal verification

An experiment in using [Dafny](https://dafny.org) to verify GraphlessDB, starting
with the item locking protocol behind DynamoDB transactions
(`AmazonDynamoDBWithTransactions` and `VersionedItemStore`).

Run `utils/run-verification.sh`. It needs `z3` on the `PATH`; Dafny itself is
restored as a local .NET tool.

| File | Contents |
| --- | --- |
| [`BUGS.md`](BUGS.md) | Every bug found by this process, and whether it has been fixed |
| `LockRelease.dfy` | What to write when releasing a lock: the C# logic, and what it replaced |
| `Protocol.dfy` | One item, one transaction and any number of concurrent processes, with the safety theorem |
| `Counterexamples.dfy` | Schedules that broke the original design, and why each part of the fix is needed |
| `ReleaseDecisions.csv` | Generated from `LockRelease.dfy`, and compared with the C# by `LockReleaseConformanceTests` |

## Results

The original design was not correct: three schedules corrupted data. It has been
replaced by one that `FixedIsCorrect` proves safe, for any interleaving, any
number of processes, and crashes at any point. An item changes only under its
lock, ends with the committed value or exactly its original one, and is never left
locked by a finished transaction.

`LockProtocolTests` replays those schedules against the C#. [`BUGS.md`](BUGS.md)
describes each bug and the fix.

## What is and is not covered

The proofs are about a model, not the C# itself. The release decision is checked
against the C# for every input. The order of steps in `Protocol.dfy` was
transcribed by hand, and is supported only by the replayed schedules.

The model covers a single item, and assumes other transactions respect our lock.
It leaves out reads at each isolation level, batching across several items,
quick transactions, housekeeping deleting transaction rows, and expression
parsing. It proves that a lone process can finish a decided transaction, but not
that contending processes always make progress.
