include "LockDecision.dfy"

// What to do with a transaction, given its state, and with an item, given its lock.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// AmazonDynamoDBWithTransactions, TransactionStore, VersionedItemStore and the
// services that read items call. TransactionDecisions.dfy proves what follows.
module TransactionDecision {
  import opened LockDecision

  datatype State = Active | Committing | RollingBack | Committed | RolledBack

  // How a state is stored: one letter, and whether everything has been tidied up
  datatype Mark = Pending | Commit | Rollback

  predicate Commits(s: State) { s.Committing? || s.Committed? }
  predicate IsFinal(s: State) { s.Committed? || s.RolledBack? }

  function MarkOf(s: State): Mark {
    if s.Active? then Pending else if Commits(s) then Commit else Rollback
  }

  function StateOf(m: Mark, final: bool): State {
    match m
    case Pending => Active
    case Commit => if final then Committed else Committing
    case Rollback => if final then RolledBack else RollingBack
  }

  // The state once the outcome is chosen, and once it has been tidied up
  function Decided(rollback: bool): State { if rollback then RollingBack else Committing }
  function Tidied(commits: bool): State { if commits then Committed else RolledBack }

  // A caller asks for an outcome
  datatype Completion =
    | Decide              // nothing is decided yet, so it can be
    | AsAsked             // that is already the outcome
    | HasCommitted        // the C# throws TransactionCommittedException
    | HasRolledBack       // the C# throws TransactionRolledBackException

  function Complete(s: State, rollback: bool): Completion {
    if s.Active? then Decide
    else if Commits(s) != rollback then AsAsked
    else if Commits(s) then HasCommitted
    else HasRolledBack
  }

  // Whether the outcome is known, so all that is left is to release the items
  predicate NeedsTidying(s: State) { s.Committing? || s.RollingBack? }

  datatype Housekeeping = Leave | Remove | Finish

  // Old enough to remove, if it is final, or to roll back, if it is active
  function KeepHouse(s: State, removable: bool, abandoned: bool): Housekeeping {
    if IsFinal(s) then (if removable then Remove else Leave)
    else if s.Active? && !abandoned then Leave
    else Finish
  }

  datatype Resolution = LeaveAlone | FinishCommit | RollBack

  // Another transaction has locked an item that this one needs
  function Resolve(s: State, stale: bool): Resolution {
    if !stale || IsFinal(s) then LeaveAlone
    else if s.Committing? then FinishCommit
    else RollBack
  }

  // Items

  predicate Writes(a: Action) { !IsRead(a) }

  // Before an item is locked it is not known whether it exists. A put is the only
  // request that is usually for an item that does not.
  predicate GuessExists(a: Action, mentionsExists: bool) { a.Put? ==> mentionsExists }

  // A row that is only there so that an item that does not exist can be locked
  predicate IsPlaceholder(transient: bool, applied: bool) { transient && !applied }

  // Whether the item does not exist, as far as the transaction that locked it is concerned
  predicate IsMissing(a: Action, transient: bool, applied: bool) {
    a.Delete? || IsPlaceholder(transient, applied)
  }

  // What is known of an item once its lock was refused, for the second attempt
  datatype Found = Found(present: bool, transient: bool, applied: bool)

  function Correct(isEmpty: bool, transient: bool, applied: bool): Found {
    var present := !isEmpty || transient;
    Found(present, !present || transient, applied)
  }

  // The first write to an item is the only one that saves what it was
  predicate NeedsBackup(ours: bool, transient: bool, applied: bool) { ours && !transient && !applied }

  // How a request is applied to an item that is locked
  datatype Application =
    | Send                // the request, on condition of the lock
    | CheckApplied        // it was applied by an earlier attempt, so only check that
    | CheckCondition      // an item is deleted when it is released, but its condition is checked now
    | Omit

  function Apply(a: Action, applied: bool, hasCondition: bool): Application {
    if applied then CheckApplied
    else if a.ConditionCheck? then CheckCondition
    else if a.Delete? then (if hasCondition then CheckCondition else Omit)
    else Send
  }

  // Whether an item is still as it was when it was locked, going by the row that a refused write found. If so it was
  // refused because of the caller's condition, and otherwise because the lock had gone or another process had applied it.
  predicate HasLock(ours: bool, applied: bool, wasApplied: bool) { ours && applied == wasApplied }

  // Attempts are numbered from 1. Where they are numbered from 0, the limit is how many more to make after the first.
  predicate TryAgain(attempt: nat, limit: nat) { attempt < limit }

  // How many items fit in a request that also checks the transaction
  function LockBatchSize(limit: nat): (size: nat)
    ensures size > 0
  {
    if limit > 1 then limit - 1 else 1
  }

  // A small write is made without locks
  predicate IsQuick(enabled: bool, count: nat, limit: nat) { enabled && count <= limit }
}
