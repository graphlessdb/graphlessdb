include "ReadDecision.dfy"
include "Protocol.dfy"

// Proof that a committed read returns the value that was committed at the
// instant the item was read, whatever else is running.
//
// Since the instant is the same for every item in one TransactGetItems, those
// items are also consistent with each other: a transaction is seen whole or not
// at all.
module Reads {
  import opened LockDecision
  import opened LockRelease
  import opened Protocol
  import opened ReadDecision

  // The committed value of an item that is free or that we have locked.
  ghost function CommittedValue(c: Config, s: State): Option<int> {
    if !s.item.Ours() then s.item.value
    else if s.tx.Matches(false) then c.op.Result(s.before)
    else s.before
  }

  ghost predicate Follows(c: Config, s: State, steps: seq<Step>, t: State)
    decreases |steps|
  {
    if |steps| == 0 then s == t
    else
      var u := Do(c, s, steps[0]);
      u.Some? && Follows(c, u.value, steps[1..], t)
  }

  // What looking up the transaction at `t` says of it, for an item read at `s`.
  // `known` is whether it was already known to have committed before `s`.
  ghost predicate SeenAs(holder: Holder, known: bool, t: State) {
    match holder
    case Uncommitted => !known && !t.tx.Matches(false)
    case CommittedBeforeRead => known
    case CommittedSinceRead => !known && t.tx.Matches(false)
    case Missing => true
  }

  // ---- Facts about time passing ----------------------------------------------

  ghost predicate ReadInv(c: Config, s: State) {
    && Inv(c, s)
    && (s.image.Some? ==> s.everLocked && s.image == s.before)
  }

  lemma StepFacts(c: Config, s: State, step: Step, t: State)
    requires c.design.guardedRelease && c.design.fencedAcquire && c.design.guardedBackup
    requires ReadInv(c, s) && Do(c, s, step) == Some(t)
    ensures ReadInv(c, t)
    ensures s.tx.Matches(false) ==> t.tx.Matches(false)
    ensures s.everLocked ==> t.everLocked && t.before == s.before
  {
    StepPreservesInv(c, s, step, t);
    if !step.Others? { assert ProcOk(c, s, s.procs[step.p]); }
  }

  lemma RunFacts(c: Config, s: State, steps: seq<Step>, t: State)
    requires c.design.guardedRelease && c.design.fencedAcquire && c.design.guardedBackup
    requires ReadInv(c, s) && Follows(c, s, steps, t)
    ensures ReadInv(c, t)
    ensures s.tx.Matches(false) ==> t.tx.Matches(false)
    ensures s.everLocked ==> t.everLocked && t.before == s.before
    decreases |steps|
  {
    if |steps| > 0 {
      var u := Do(c, s, steps[0]).value;
      StepFacts(c, s, steps[0], u);
      RunFacts(c, u, steps[1..], t);
    }
  }

  // ---- The theorem -------------------------------------------------------------

  // The item is read at `read`. Its transaction is looked up at `lookedUp`, and the
  // image fetched at `fetched`, each any number of steps later.
  lemma CommittedReadIsCorrect(
    c: Config, start: State, toRead: seq<Step>, read: State, toLookUp: seq<Step>, lookedUp: State,
    toFetch: seq<Step>, fetched: State, known: bool, holder: Holder)
    requires c.design == Fixed
    requires Init(start)
    requires Follows(c, start, toRead, read)
    requires Follows(c, read, toLookUp, lookedUp)
    requires Follows(c, lookedUp, toFetch, fetched)
    requires read.item.lock != Some(Them)   // the lock is ours, whichever transaction we are
    requires known ==> read.tx.Matches(false)
    requires SeenAs(holder, known, lookedUp)
    ensures match CommittedRead(read.item.lock.Some?, read.item.applied, read.item.transient, holder, c.op.Action())
            case TheItem => read.item.value == CommittedValue(c, read)
            case Nothing => CommittedValue(c, read) == None
            case TheImage => fetched.image.Some? ==> fetched.image == CommittedValue(c, read)
            case ReadAgain => true
  {
    InitEstablishesInv(c, start);
    RunFacts(c, start, toRead, read);
    RunFacts(c, read, toLookUp, lookedUp);
    RunFacts(c, lookedUp, toFetch, fetched);
    assert read.item.lock.Some? ==> read.item.lock.value.Us? || read.item.lock.value.Them?;
  }

  // Reading again is needed only if the transaction finished or committed
  // meanwhile. One that is still running leaves its image in place.
  lemma RunningTransactionNeedsNoRetry(c: Config, s: State)
    requires c.design == Fixed && ReadInv(c, s)
    requires s.item.Ours() && s.tx.Active?
    ensures var r := CommittedRead(true, s.item.applied, s.item.transient, Uncommitted, c.op.Action());
            !r.ReadAgain? && (r.TheImage? ==> s.image.Some?)
  {}

  // The logic this replaced returned the item if a transaction had committed, so a
  // deleted item could still be read.
  lemma OriginalReadReturnedDeletedItems()
    ensures exists c: Config, s: State ::
              && c.design == Fixed && Inv(c, s) && s.item.Ours() && s.tx.Matches(false)
              && s.item.value != CommittedValue(c, s)
  {
    var c := Config(Fixed, DeleteOp);
    var s := State(Item(Some(1), Some(Us), false, false), Committing, Some(1), map[], Some(1), true);
    assert Inv(c, s) && s.item.value != CommittedValue(c, s);
  }
}
