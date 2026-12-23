include "Protocol.dfy"

// Schedules under which the original C# broke atomicity or isolation.
// Each is replayed against the fixed C# in LockProtocolTests.
//
// In all of them our transaction adds 10 to an item that holds 1.
module Counterexamples {
  import opened LockDecision
  import opened LockRelease
  import opened Protocol

  ghost function Start(): State {
    State(Item(Some(1), None, false, false), Active, None,
          map[0 := Idle, 1 := Idle, 2 := Idle], None, false)
  }

  // Runs the steps, all of which must be possible.
  ghost function Run(c: Config, s: State, steps: seq<Step>): Option<State>
    decreases |steps|
  {
    if |steps| == 0 then Some(s)
    else
      var t := Do(c, s, steps[0]);
      if t.None? then None else Run(c, t.value, steps[1..])
  }

  // Extends a run by one step. Evaluating schedules a step at a time keeps the
  // proofs below fast and insensitive to the solver version.
  lemma Then(c: Config, s: State, done: seq<Step>, step: Step) returns (t: State, done': seq<Step>)
    requires Run(c, Start(), done) == Some(s)
    requires Do(c, s, step).Some?
    ensures Some(t) == Do(c, s, step)
    ensures done' == done + [step]
    ensures Run(c, Start(), done') == Some(t)
  {
    t := Do(c, s, step).value;
    done' := done + [step];
    RunAppend(c, Start(), done, step);
  }

  lemma RunAppend(c: Config, s: State, steps: seq<Step>, last: Step)
    ensures Run(c, s, steps + [last]) ==
            (var t := Run(c, s, steps); if t.None? then None else Do(c, t.value, last))
    decreases |steps|
  {
    if |steps| == 0 {
      assert steps + [last] == [last];
      var t := Do(c, s, last);
      if t.Some? { assert Run(c, t.value, [last][1..]) == t; }
    } else {
      assert (steps + [last])[1..] == steps[1..] + [last];
      var t := Do(c, s, steps[0]);
      if t.Some? { RunAppend(c, t.value, steps[1..], last); }
    }
  }

  // If a correct run is extended by a step, that step is correct too.
  lemma LastStepCorrect(c: Config, s: State, steps: seq<Step>, last: Step)
    requires Correct(c, s, steps + [last])
    ensures var t := Run(c, s, steps);
            t.Some? ==>
              var u := Do(c, t.value, last);
              u.Some? ==> StepCorrect(c, t.value, last, u.value)
    decreases |steps|
  {
    if |steps| == 0 {
      assert steps + [last] == [last];
    } else {
      assert (steps + [last])[1..] == steps[1..] + [last];
      var t := Do(c, s, steps[0]);
      if t.Some? { LastStepCorrect(c, t.value, steps[1..], last); }
    }
  }

  ghost const OtherProcessRollsBack := [
    MarkRollingBack(1), LoadImages(1), ReadItem(1), Release(1), DeleteImages(1), Finalise(1)]

  ghost const ClientApplies := [Acquire(0), Backup(0), Check(0), Apply(0)]

  // 1. Late apply. The client stalls before locking, and the transaction is
  // rolled back meanwhile. The client then locks the item, sees that the
  // transaction is finished only after applying its write, and reverts using
  // its pre-apply snapshot, so it unlocks the item without restoring it.
  ghost const LateApply := OtherProcessRollsBack + [
    Acquire(0), Backup(0), Check(0), Apply(0), LoadRevertImage(0)]

  // 2. Apply during rollback. The client applies its write after the process
  // rolling back has read the item, but before that process unlocks it.
  ghost const ApplyDuringRollback := [
    Acquire(0), Backup(0), Check(0),
    MarkRollingBack(1), LoadImages(1), ReadItem(1),
    Apply(0)]

  // 3. Stale restore. Two processes roll back together. One finishes, another
  // transaction commits 99, and the slower one overwrites it with the backup.
  ghost const StaleRestore := ClientApplies + [
    MarkRollingBack(1), LoadImages(1), ReadItem(1), LoadImages(2), ReadItem(2),
    Release(1), Others(Item(Some(99), None, false, false))]

  lemma LateApplyBreaksAtomicity()
    ensures var c := Config(Original, AddOp(10));
            var s := Run(c, Start(), LateApply);
            s.Some? &&
            var t := Do(c, s.value, Revert(0));
            && t.Some? && !Atomic(c, s.value, t.value)
            && t.value.tx.RolledBack? && t.value.item == Item(Some(11), None, false, false)
  {
    var c := Config(Original, AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, Release(1));
    s, done := Then(c, s, done, DeleteImages(1));
    s, done := Then(c, s, done, Finalise(1));
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, Apply(0));
    s, done := Then(c, s, done, LoadRevertImage(0));
    assert done == LateApply;
  }

  lemma ApplyDuringRollbackBreaksAtomicity()
    ensures var c := Config(Original, AddOp(10));
            var s := Run(c, Start(), ApplyDuringRollback);
            s.Some? &&
            var t := Do(c, s.value, Release(1));
            && t.Some? && !Atomic(c, s.value, t.value)
            && t.value.tx.RollingBack? && t.value.item == Item(Some(11), None, false, false)
  {
    var c := Config(Original, AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, Apply(0));
    assert done == ApplyDuringRollback;
  }

  lemma StaleRestoreBreaksIsolation()
    ensures var c := Config(Original, AddOp(10));
            var s := Run(c, Start(), StaleRestore);
            s.Some? &&
            var t := Do(c, s.value, Release(2));
            && t.Some? && !Isolated(s.value, t.value)
            && s.value.item.value == Some(99) && t.value.item.value == Some(1)
  {
    var c := Config(Original, AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, Apply(0));
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, LoadImages(2));
    s, done := Then(c, s, done, ReadItem(2));
    s, done := Then(c, s, done, Release(1));
    s, done := Then(c, s, done, Others(Item(Some(99), None, false, false)));
    assert done == StaleRestore;
  }

  lemma OriginalDesignIsNotCorrect()
    ensures exists op, s, steps :: Init(s) && !Correct(Config(Original, op), s, steps)
  {
    var c := Config(Original, AddOp(10));
    LateApplyBreaksAtomicity();
    if Correct(c, Start(), LateApply + [Revert(0)]) {
      LastStepCorrect(c, Start(), LateApply, Revert(0));
      assert false;
    }
  }

  // Neither half of the fix is enough alone.

  // Checking before applying does not stop schedule 3.
  lemma EarlyCheckAloneIsNotEnough()
    ensures var c := Config(Design(true, false, false, true, true), AddOp(10));
            var s := Run(c, Start(), StaleRestore);
            s.Some? &&
            var t := Do(c, s.value, Release(2));
            && t.Some? && !Isolated(s.value, t.value)
  {
    var c := Config(Design(true, false, false, true, true), AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, Apply(0));
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, LoadImages(2));
    s, done := Then(c, s, done, ReadItem(2));
    s, done := Then(c, s, done, Release(1));
    s, done := Then(c, s, done, Others(Item(Some(99), None, false, false)));
    assert done == StaleRestore;
  }

  // Fencing without the guards does not stop schedule 3 either.
  lemma FenceAloneIsNotEnough()
    ensures var c := Config(Design(true, false, true, true, true), AddOp(10));
            var s := Run(c, Start(), StaleRestore);
            s.Some? &&
            var t := Do(c, s.value, Release(2));
            && t.Some? && !Isolated(s.value, t.value)
  {
    var c := Config(Design(true, false, true, true, true), AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, Apply(0));
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, LoadImages(2));
    s, done := Then(c, s, done, ReadItem(2));
    s, done := Then(c, s, done, Release(1));
    s, done := Then(c, s, done, Others(Item(Some(99), None, false, false)));
    assert done == StaleRestore;
  }

  // Guards without the fence let a client lock an item for a transaction that
  // has already finished. If it then crashes, nobody releases that lock.
  lemma GuardsAloneAreNotEnough()
    ensures var c := Config(Design(true, true, false, true, true), AddOp(10));
            var s := Run(c, Start(), OtherProcessRollsBack);
            s.Some? &&
            var t := Do(c, s.value, Acquire(0));
            && t.Some? && !NoStrandedLock(t.value)
  {
    var c := Config(Design(true, true, false, true, true), AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, Release(1));
    s, done := Then(c, s, done, DeleteImages(1));
    s, done := Then(c, s, done, Finalise(1));
    assert done == OtherProcessRollsBack;
  }

  // 4. Crash after backup. A client stops after saving the backup. When another
  // process tries to finish the work, it fails because the backup exists.
  ghost const CrashAfterBackup := [Acquire(0), Backup(0), Crash(0), Acquire(1)]

  lemma FailingOnExistingBackupPreventsCommit()
    ensures var c := Config(Design(true, true, true, false, true), AddOp(10));
            var s := Run(c, Start(), CrashAfterBackup);
            s.Some? &&
            var t := Do(c, s.value, Backup(1));
            t.Some? && t.value.procs[1].Idle? && t.value.tx.Active? && !t.value.item.applied
  {
    var c := Config(Design(true, true, true, false, true), AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Crash(0));
    s, done := Then(c, s, done, Acquire(1));
    assert done == CrashAfterBackup;
  }

  // Guards against a vacuous theorem: the safe design can still commit and
  // roll back.
  ghost const Safe := Config(Fixed, AddOp(10))

  ghost const Completes := [LoadImages(0), ReadItem(0), Release(0), DeleteImages(0), Finalise(0)]

  lemma SafeDesignCanCommit()
    ensures var s := Run(Safe, Start(), ClientApplies + [MarkCommitting(0)] + Completes);
            s.Some? && s.value.tx == Committed && s.value.item == Item(Some(11), None, false, false)
  {
    var c := Safe;
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, Apply(0));
    s, done := Then(c, s, done, MarkCommitting(0));
    s, done := Then(c, s, done, LoadImages(0));
    s, done := Then(c, s, done, ReadItem(0));
    s, done := Then(c, s, done, Release(0));
    s, done := Then(c, s, done, DeleteImages(0));
    s, done := Then(c, s, done, Finalise(0));
    assert done == ClientApplies + [MarkCommitting(0)] + Completes;
  }

  lemma SafeDesignCanRollBack()
    ensures var s := Run(Safe, Start(), ClientApplies + [MarkRollingBack(0)] + Completes);
            s.Some? && s.value.tx == RolledBack && s.value.item == Item(Some(1), None, false, false)
  {
    var c := Safe;
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, Backup(0));
    s, done := Then(c, s, done, Check(0));
    s, done := Then(c, s, done, Apply(0));
    s, done := Then(c, s, done, MarkRollingBack(0));
    s, done := Then(c, s, done, LoadImages(0));
    s, done := Then(c, s, done, ReadItem(0));
    s, done := Then(c, s, done, Release(0));
    s, done := Then(c, s, done, DeleteImages(0));
    s, done := Then(c, s, done, Finalise(0));
    assert done == ClientApplies + [MarkRollingBack(0)] + Completes;
  }

  // Without the guard on backups, a process that stalls before backing up the item
  // can save the value of a later transaction, which a reader could then be given.
  lemma UnguardedBackupSavesTheWrongValue()
    ensures var c := Config(Design(true, true, true, true, false), AddOp(10));
            exists done: seq<Step>, s :: Run(c, Start(), done) == Some(s)
              && s.image == Some(99) && s.before == Some(1)
  {
    var c := Config(Design(true, true, true, true, false), AddOp(10));
    var s, done := Start(), [];
    s, done := Then(c, s, done, Acquire(0));
    s, done := Then(c, s, done, MarkRollingBack(1));
    s, done := Then(c, s, done, LoadImages(1));
    s, done := Then(c, s, done, ReadItem(1));
    s, done := Then(c, s, done, Release(1));
    s, done := Then(c, s, done, DeleteImages(1));
    s, done := Then(c, s, done, Others(Item(Some(99), None, false, false)));
    s, done := Then(c, s, done, Backup(0));
  }
}
