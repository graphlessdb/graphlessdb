include "LockRelease.dfy"

// The life of one item under one transaction ("Us"), driven by any number of
// concurrent processes. Several processes can drive the same transaction: the
// client that started it, a client that hit its lock and is resolving the
// conflict, and housekeeping. Every other transaction is folded into `Others`,
// which may do anything to the item while we do not hold its lock.
//
// Each step is one atomic DynamoDB call, so every interleaving is a list of steps.
module Protocol {
  import opened LockDecision
  import opened LockRelease

  // The request the transaction makes of this item. Add exists because, unlike
  // Put, applying it twice is visible.
  datatype Op = ReadOp | PutOp(v: int) | AddOp(n: int) | DeleteOp {
    predicate IsWrite() { PutOp? || AddOp? }

    predicate IsMutating() { !ReadOp? }

    function Action(): Action {
      match this
      case ReadOp => Get
      case PutOp(_) => Put
      case AddOp(_) => Update
      case DeleteOp => Delete
    }

    // The value the item must have once the transaction commits.
    function Result(before: Option<int>): Option<int> {
      match this
      case ReadOp => before
      case PutOp(v) => Some(v)
      case AddOp(n) => Some((if before.Some? then before.value else 0) + n)
      case DeleteOp => None
    }
  }

  datatype Design = Design(
    checksBeforeApply: bool,  // stop if the transaction has finished, before applying rather than after
    guardedRelease: bool,     // use GuardedRelease
    fencedAcquire: bool,      // take the lock only if the transaction row is still Active, atomically
    keepsBackup: bool,        // if a backup exists already, carry on with it rather than failing
    guardedBackup: bool)      // back up only an item we still have locked

  // The C# before and after the fix.
  const Original := Design(false, false, false, false, false)
  const Fixed := Design(true, true, true, true, true)

  datatype Config = Config(design: Design, op: Op)

  datatype TxState = Active | Committing | Committed | RollingBack | RolledBack {
    predicate Final() { Committed? || RolledBack? }
    predicate Matches(rollback: bool) {
      if rollback then RollingBack? || RolledBack? else Committing? || Committed?
    }
  }

  // Where a process has got to, and what it remembers from earlier reads.
  datatype Proc =
    | Idle
    // ProcessRequestAsync
    | Acquired(seen: Snapshot)
    | BackedUp(seen: Snapshot)
    | Checked(seen: Snapshot)
    | LateChecked(seen: Snapshot)
    | Applied
    | Reverting(seen: Snapshot)
    | RevertReady(seen: Snapshot, image: Option<int>)
    // ProcessTransactionAsync, for Committing and RollingBack
    | ImagesLoaded(rollback: bool, image: Option<int>)
    | ReleaseReady(rollback: bool, image: Option<int>, seen: Snapshot)
    | Released(rollback: bool)
    | ImagesDeleted(rollback: bool)

  datatype State = State(
    item: Item,
    tx: TxState,
    image: Option<int>,
    procs: map<nat, Proc>,
    ghost before: Option<int>,  // the item's value when we last took its lock
    ghost everLocked: bool)

  datatype Step =
    | Acquire(p: nat)
    | Backup(p: nat)
    | Check(p: nat)
    | Apply(p: nat)
    | LoadRevertImage(p: nat)
    | Revert(p: nat)
    | MarkCommitting(p: nat)
    | MarkRollingBack(p: nat)
    | LoadImages(p: nat)
    | ReadItem(p: nat)
    | Release(p: nat)
    | DeleteImages(p: nat)
    | Finalise(p: nat)
    | Crash(p: nat)
    | Others(item: Item)

  function Release_(c: Config, rollback: bool, s: Snapshot, image: Option<int>): Write {
    if c.design.guardedRelease then GuardedRelease(c.op.Action(), rollback, s, image.Some?)
    else OriginalRelease(c.op.Action(), rollback, s, image.Some?)
  }

  // The state after a step, or None if the step is not possible now. A failed
  // condition throws in the C#, abandoning the process, so it returns to Idle.
  // The exception is Release, which reads the item again and retries.
  ghost function Do(c: Config, s: State, step: Step): Option<State> {
    if step.Others? then
      if !s.item.Ours() && step.item.Valid() && !step.item.Ours()
      then Some(s.(item := step.item)) else None
    else if step.p !in s.procs then None
    else
      var p := step.p;
      var pc := s.procs[p];
      match step
      case Acquire(_) =>
        if !pc.Idle? || s.item.lock == Some(Them) || (c.design.fencedAcquire && !s.tx.Active?) then None
        else if s.item.Ours() then Some(s.(procs := s.procs[p := Acquired(Observe(s.item))]))
        else
          var locked := Item(s.item.value, Some(Us), false, s.item.value.None?);
          Some(s.(item := locked, before := s.item.value, everLocked := true,
                  procs := s.procs[p := Acquired(Observe(locked))]))
      case Backup(_) =>
        if !pc.Acquired? then None
        else if c.op.IsMutating() && s.item.value.Some? && !s.item.applied && !s.item.transient
                && (c.design.guardedBackup ==> s.item.Ours()) then
          if s.image.Some? then
            Some(s.(procs := s.procs[p := if c.design.keepsBackup then BackedUp(pc.seen) else Idle]))
          else Some(s.(image := s.item.value, procs := s.procs[p := BackedUp(pc.seen)]))
        else Some(s.(procs := s.procs[p := BackedUp(pc.seen)]))
      case Check(_) =>
        // On Committing or RollingBack the C# first completes the transaction,
        // which is the Release steps below, so this waits for a final state.
        if !pc.BackedUp? then None
        else if s.tx.Active? then Some(s.(procs := s.procs[p := Checked(pc.seen)]))
        else if !s.tx.Final() then None
        else if c.design.checksBeforeApply then Some(s.(procs := s.procs[p := Reverting(pc.seen)]))
        else Some(s.(procs := s.procs[p := LateChecked(pc.seen)]))
      case Apply(_) =>
        if !pc.Checked? && !pc.LateChecked? then None
        else
          var next := if pc.Checked? then Applied else Reverting(pc.seen);
          if !c.op.IsWrite() || pc.seen.applied then Some(s.(procs := s.procs[p := next]))
          else if s.item.Ours() && !s.item.applied then
            Some(s.(item := s.item.(value := c.op.Result(s.item.value), applied := true),
                    procs := s.procs[p := next]))
          else Some(s.(procs := s.procs[p := Idle]))
      case LoadRevertImage(_) =>
        if !pc.Reverting? then None
        else Some(s.(procs := s.procs[p := RevertReady(pc.seen, s.image)]))
      case Revert(_) =>
        if !pc.RevertReady? then None
        else
          var r := Execute(Release_(c, true, pc.seen, pc.image), s.item, pc.image);
          Some(s.(item := if r.Some? then r.value else s.item, procs := s.procs[p := Idle]))
      case MarkCommitting(_) =>
        // Commit first makes sure every request has been applied.
        if !pc.Applied? || !s.tx.Active? then None
        else Some(s.(tx := Committing, procs := s.procs[p := Idle]))
      case MarkRollingBack(_) =>
        if !s.tx.Active? then None
        else Some(s.(tx := RollingBack, procs := s.procs[p := Idle]))
      case LoadImages(_) =>
        if !pc.Idle? then None
        else if s.tx.RollingBack? then Some(s.(procs := s.procs[p := ImagesLoaded(true, s.image)]))
        else if s.tx.Committing? then Some(s.(procs := s.procs[p := ImagesLoaded(false, None)]))
        else None
      case ReadItem(_) =>
        if !pc.ImagesLoaded? then None
        else Some(s.(procs := s.procs[p := ReleaseReady(pc.rollback, pc.image, Observe(s.item))]))
      case Release(_) =>
        if !pc.ReleaseReady? then None
        else
          var r := Execute(Release_(c, pc.rollback, pc.seen, pc.image), s.item, pc.image);
          if r.Some? then Some(s.(item := r.value, procs := s.procs[p := Released(pc.rollback)]))
          else Some(s.(procs := s.procs[p := ImagesLoaded(pc.rollback, pc.image)]))
      case DeleteImages(_) =>
        if !pc.Released? then None
        else Some(s.(image := None, procs := s.procs[p := ImagesDeleted(pc.rollback)]))
      case Finalise(_) =>
        if !pc.ImagesDeleted? then None
        else
          var tx := if s.tx.RollingBack? && pc.rollback then RolledBack
                    else if s.tx.Committing? && !pc.rollback then Committed else s.tx;
          Some(s.(tx := tx, procs := s.procs[p := Idle]))
      case Crash(_) => Some(s.(procs := s.procs[p := Idle]))
  }

  ghost predicate Init(s: State) {
    && s.item.Valid() && !s.item.Ours()
    && s.tx.Active? && s.image.None? && !s.everLocked
    && forall p <- s.procs :: s.procs[p].Idle?
  }

  // ---- What it means to be correct ------------------------------------------

  // Isolation: we change an item only by locking it when it is free, or while
  // we hold its lock.
  ghost predicate Isolated(s: State, t: State) {
    s.item != t.item && !s.item.Ours() ==>
      s.item.lock.None? && t.item.Ours() && t.item.value == s.item.value
  }

  // Atomicity: when our lock goes, the item holds the committed result if we
  // committed, and exactly its original value if we rolled back.
  ghost predicate Atomic(c: Config, s: State, t: State) {
    s.item.Ours() && !t.item.Ours() ==>
      || (s.tx.Matches(false) && t.item.value == c.op.Result(s.before))
      || (s.tx.Matches(true) && t.item.value == s.before)
  }

  // No stranded locks: a finished transaction holds nothing.
  ghost predicate NoStrandedLock(t: State) { t.tx.Final() ==> !t.item.Ours() }

  ghost predicate StepCorrect(c: Config, s: State, step: Step, t: State) {
    (step.Others? || Isolated(s, t)) && Atomic(c, s, t) && NoStrandedLock(t)
  }

  ghost predicate Correct(c: Config, s: State, steps: seq<Step>)
    decreases |steps|
  {
    |steps| == 0 ||
    var t := Do(c, s, steps[0]);
    t.None? || (StepCorrect(c, s, steps[0], t.value) && Correct(c, t.value, steps[1..]))
  }

  // ---- Proof that guarded release and fenced acquire are sufficient ----------

  ghost predicate SeenOk(s: State, seen: Snapshot) {
    && seen.lock == Some(Us)
    && (s.item.Ours() ==> seen.transient == s.item.transient && (seen.applied ==> s.item.applied))
  }

  ghost predicate ImageOk(s: State, image: Option<int>) {
    s.item.Ours() && image.Some? ==> image == s.before
  }

  ghost predicate BackupTaken(c: Config, s: State) {
    s.item.Ours() && c.op.IsMutating() && !s.item.transient ==> s.image.Some?
  }

  ghost predicate ProcOk(c: Config, s: State, pc: Proc) {
    match pc
    case Idle => true
    case Acquired(seen) => s.everLocked && SeenOk(s, seen)
    case BackedUp(seen) => s.everLocked && SeenOk(s, seen) && BackupTaken(c, s)
    case Checked(seen) => s.everLocked && SeenOk(s, seen) && BackupTaken(c, s)
    case LateChecked(_) => s.tx.Final()
    case Applied => s.everLocked && (s.item.Ours() && c.op.IsWrite() ==> s.item.applied)
    case Reverting(_) => s.tx.Final()
    case RevertReady(_, _) => s.tx.Final()
    case ImagesLoaded(rollback, image) => s.tx.Matches(rollback) && ImageOk(s, image)
    case ReleaseReady(rollback, image, seen) =>
      && s.tx.Matches(rollback) && ImageOk(s, image)
      && (s.item.Ours() ==> SeenOk(s, seen))
    case Released(rollback) => s.tx.Matches(rollback) && !s.item.Ours()
    case ImagesDeleted(rollback) => s.tx.Matches(rollback) && !s.item.Ours()
  }

  ghost predicate Inv(c: Config, s: State) {
    && s.item.Valid()
    && (s.item.Ours() ==>
          && s.everLocked && !s.tx.Final()
          && s.item.transient == s.before.None?
          && (s.item.applied ==> c.op.IsWrite() && s.item.value == c.op.Result(s.before))
          && (!s.item.applied ==> s.item.value == s.before)
          && (s.item.applied ==> BackupTaken(c, s))
          && (s.tx.Committing? && c.op.IsWrite() ==> s.item.applied))
    && (s.everLocked && s.tx.Active? ==> s.item.Ours())
    && (s.tx.Matches(false) ==> s.everLocked)
    && ImageOk(s, s.image)
    && (!s.everLocked ==> s.image.None?)
    && forall p <- s.procs :: ProcOk(c, s, s.procs[p])
  }

  lemma InitEstablishesInv(c: Config, s: State)
    requires Init(s)
    ensures Inv(c, s)
  {}

  lemma StepPreservesInv(c: Config, s: State, step: Step, t: State)
    requires c.design.guardedRelease && c.design.fencedAcquire
    requires Inv(c, s) && Do(c, s, step) == Some(t)
    ensures Inv(c, t) && StepCorrect(c, s, step, t)
  {
    if !step.Others? {
      assert ProcOk(c, s, s.procs[step.p]);
      assert s.item.lock.Some? ==> s.item.lock.value.Us? || s.item.lock.value.Them?;
    }
    forall p <- t.procs ensures ProcOk(c, t, t.procs[p]) {
      assert ProcOk(c, s, s.procs[p]);
    }
  }

  lemma RunCorrect(c: Config, s: State, steps: seq<Step>)
    requires c.design.guardedRelease && c.design.fencedAcquire
    requires Inv(c, s)
    ensures Correct(c, s, steps)
    decreases |steps|
  {
    if |steps| > 0 {
      var t := Do(c, s, steps[0]);
      if t.Some? {
        StepPreservesInv(c, s, steps[0], t.value);
        RunCorrect(c, t.value, steps[1..]);
      }
    }
  }

  // Main theorem: for any operation, any starting item, any number of processes
  // crashing anywhere, and any interleaving, the design is correct.
  // Nothing is assumed about checksBeforeApply, keepsBackup or guardedBackup, which
  // matter for the errors a caller sees, recovery and reads, but not for safety.
  lemma GuardedAndFencedIsCorrect(c: Config, s: State, steps: seq<Step>)
    requires c.design.guardedRelease && c.design.fencedAcquire
    requires Init(s)
    ensures Correct(c, s, steps)
  {
    InitEstablishesInv(c, s);
    RunCorrect(c, s, steps);
  }

  lemma FixedIsCorrect(op: Op, s: State, steps: seq<Step>)
    requires Init(s)
    ensures Correct(Config(Fixed, op), s, steps)
  {
    GuardedAndFencedIsCorrect(Config(Fixed, op), s, steps);
  }

  // Recovery: whatever crashed earlier, once the outcome is decided one idle
  // process running alone finishes the transaction.
  lemma LoneProcessCanFinish(c: Config, s: State, p: nat)
    requires c.design.guardedRelease && c.design.fencedAcquire
    requires Inv(c, s)
    requires p in s.procs && s.procs[p].Idle?
    requires s.tx.Committing? || s.tx.RollingBack?
    ensures var s1 := Do(c, s, LoadImages(p));
            s1.Some? &&
            var s2 := Do(c, s1.value, ReadItem(p));
            s2.Some? &&
            var s3 := Do(c, s2.value, Release(p));
            s3.Some? &&
            var s4 := Do(c, s3.value, DeleteImages(p));
            s4.Some? &&
            var s5 := Do(c, s4.value, Finalise(p));
            s5.Some? && s5.value.tx.Final() && !s5.value.item.Ours()
  {}

  // Recovery before the outcome is decided: wherever another process stopped,
  // one idle process running alone can apply the write and commit.
  lemma LoneProcessCanCommit(c: Config, s: State, p: nat)
    requires c.design.guardedRelease && c.design.fencedAcquire && c.design.keepsBackup
    requires Inv(c, s)
    requires p in s.procs && s.procs[p].Idle?
    requires s.tx.Active? && s.item.lock != Some(Them)
    ensures var s1 := Do(c, s, Acquire(p));
            s1.Some? &&
            var s2 := Do(c, s1.value, Backup(p));
            s2.Some? &&
            var s3 := Do(c, s2.value, Check(p));
            s3.Some? &&
            var s4 := Do(c, s3.value, Apply(p));
            s4.Some? &&
            var s5 := Do(c, s4.value, MarkCommitting(p));
            s5.Some? && s5.value.tx.Committing? && Inv(c, s5.value)
  {
    var s1 := Do(c, s, Acquire(p)).value;
    StepPreservesInv(c, s, Acquire(p), s1);
    var s2 := Do(c, s1, Backup(p)).value;
    StepPreservesInv(c, s1, Backup(p), s2);
    var s3 := Do(c, s2, Check(p)).value;
    StepPreservesInv(c, s2, Check(p), s3);
    var s4 := Do(c, s3, Apply(p)).value;
    StepPreservesInv(c, s3, Apply(p), s4);
    var s5 := Do(c, s4, MarkCommitting(p)).value;
    StepPreservesInv(c, s4, MarkCommitting(p), s5);
  }
}
