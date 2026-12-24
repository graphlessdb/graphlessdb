include "TransactionDecision.dfy"
include "LockRelease.dfy"
include "ReadDecision.dfy"

// Proofs about TransactionDecision.dfy, which decides what to do with a transaction
// and the items it has locked.
module TransactionDecisions {
  import opened LockDecision
  import opened TransactionDecision
  import ReadDecision

  // A state reads back as it was written
  lemma StatesReadBack(s: State)
    ensures StateOf(MarkOf(s), IsFinal(s)) == s
  {}

  // Which states a transaction can move between
  predicate Follows(before: State, after: State) {
    || before == after
    || (before.Active? && NeedsTidying(after))
    || (before.Committing? && after.Committed?)
    || (before.RollingBack? && after.RolledBack?)
  }

  // An outcome is only ever chosen once, and tidying up keeps to it
  lemma OutcomesAreKept(s: State, rollback: bool)
    ensures Complete(s, rollback).Decide? ==> Follows(s, Decided(rollback))
    ensures !Complete(s, rollback).Decide? <==> !s.Active?
    ensures NeedsTidying(s) ==> Follows(s, Tidied(Commits(s))) && (Commits(Tidied(Commits(s))) <==> Commits(s))
  {}

  lemma DecidedStatesStay(a: State, b: State, c: State)
    requires Follows(a, b) && Follows(b, c) && !a.Active?
    ensures Commits(a) == Commits(c)
  {}

  // A caller is told what happened, whichever it asked for
  lemma CallersAreToldTheTruth(s: State, rollback: bool)
    ensures Complete(s, rollback).AsAsked? ==> Commits(s) == !rollback
    ensures Complete(s, rollback).HasCommitted? ==> Commits(s) && rollback
    ensures Complete(s, rollback).HasRolledBack? ==> !s.Active? && !Commits(s) && !rollback
  {}

  // Whoever clears up after another never changes its outcome, never removes it before it is
  // tidied up, and can always finish it in the end
  lemma ClearingUpIsSafe(s: State, removable: bool, abandoned: bool, stale: bool)
    ensures KeepHouse(s, removable, abandoned).Remove? ==> IsFinal(s)
    ensures Resolve(s, stale).FinishCommit? ==> Complete(s, false).AsAsked?
    ensures Resolve(s, stale).RollBack? ==> !Commits(s)
    ensures KeepHouse(s, true, true) != Leave
    ensures !IsFinal(s) ==> Resolve(s, true) != LeaveAlone
  {}

  // The row of an item, given whether it exists
  datatype Row = NoRow | Row(empty: bool, transient: bool, applied: bool)

  // A placeholder is the only row that looks empty, and is always marked
  predicate Possible(row: Row) { row.Row? && row.empty ==> row.transient && !row.applied }

  // The second attempt to lock an item goes by what is there, whatever was guessed. The conditions
  // are those in GetAcquireLockRequest: a row that is the same in both ways, or no row.
  lemma TheSecondAttemptIsRight(row: Row)
    requires Possible(row)
    ensures row.Row? ==>
      var found := Correct(row.empty, row.transient, row.applied);
      found.present && found.transient == row.transient && found.applied == row.applied
    ensures row.NoRow? ==>
      var found := Correct(true, false, false);
      !found.present && found.transient && !found.applied
  {}

  // An item is saved before it is written for the first time, and a transaction that rolls back
  // then finds what it needs
  lemma BackupsAreEnough(a: Action, transient: bool, applied: bool)
    requires Writes(a) && !a.Delete?
    requires !applied
    ensures Apply(a, applied, false).Send?
    ensures NeedsBackup(true, transient, false) <==> !transient
    ensures !GuardedRelease(a, true, Snapshot(true, Some(Us), true, transient), !transient).Unsupported?
  {}

  // Nothing is written twice, and nothing is written for a request that only reads or deletes
  lemma AppliedOnce(a: Action, applied: bool, hasCondition: bool)
    requires !a.Get?
    ensures Apply(a, applied, hasCondition).Send? <==> !applied && (a.Put? || a.Update?)
    ensures Apply(a, applied, hasCondition).Omit? ==> a.Delete? && !hasCondition
  {}

  // A transaction sees what it has done to an item, as anyone does who reads it once it has committed
  lemma ItSeesItsOwnWrites(a: Action, transient: bool, applied: bool)
    requires applied ==> a.Put? || a.Update?
    ensures IsMissing(a, transient, applied) <==>
      ReadDecision.CommittedRead(true, applied, transient, ReadDecision.CommittedBeforeRead, a).Nothing?
  {}

  // The request that locks a batch fits, with its check that the transaction is active
  lemma LocksFit(limit: nat)
    requires limit >= 2
    ensures LockBatchSize(limit) + 1 <= limit
  {}
}
