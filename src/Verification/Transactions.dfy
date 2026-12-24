include "RequestDecision.dfy"

// Any number of transactions over any number of items, driven by any number of
// processes. Protocol.dfy proves that one item is locked, written and released
// safely by processes working from out of date reads. This builds on that: here
// each step on an item is atomic, and the question is whether a transaction as a
// whole is all or nothing.
//
// Locks and releases are taken an item at a time, which covers every way of
// splitting them into batches. A request is applied to all of its items at once,
// as it is one DynamoDB transaction.
module Transactions {
  import opened LockDecision
  import opened RequestDecision

  type Key(==)
  type TxId(==)
  type ProcId(==)

  // What a request does to one item. Its condition is on the value before.
  datatype Op = Op(action: Action, expected: Option<Option<int>>, written: Option<int>) {
    predicate IsWrite() { action.Put? || action.Update? }

    predicate Holds(before: Option<int>) { expected.None? || expected.value == before }

    function Result(before: Option<int>): Option<int> {
      if IsWrite() then written else if action.Delete? then None else before
    }
  }

  datatype TxState = Active | Committing | Committed | RollingBack | RolledBack {
    predicate Final() { Committed? || RolledBack? }
    predicate Commits() { Committing? || Committed? }
  }

  // For each item, its strongest request and which request that was
  datatype Use = Use(op: Op, request: nat)
  datatype Tx = Tx(state: TxState, uses: map<Key, Use>, count: nat)

  datatype Lock = Lock(owner: TxId, applied: bool, ghost before: Option<int>)
  datatype Row = Row(value: Option<int>, lock: Option<Lock>) {
    predicate HeldBy(t: TxId) { lock.Some? && lock.value.owner == t }
  }

  datatype State = State(
    rows: map<Key, Row>,
    txs: map<TxId, Tx>,
    images: map<(TxId, Key), Option<int>>,
    // What processes remember: requests they have seen applied, and items they
    // have seen released
    done: set<(ProcId, TxId, nat)>,
    released: set<(ProcId, TxId, Key)>,
    ghost used: set<TxId>)

  datatype Design = Design(
    remembersRequest: bool,  // remember which request was applied, not the latest one
    removesFinished: bool)   // housekeeping removes only finished transactions

  const Original := Design(false, true)
  const Fixed := Design(true, true)

  datatype Step =
    | Begin(t: TxId)
    | Append(t: TxId, request: map<Key, Op>)
    | Acquire(t: TxId, k: Key)
    | Backup(t: TxId, k: Key)
    | Apply(p: ProcId, t: TxId, r: nat)
    | Commit(p: ProcId, t: TxId)
    | RollBack(t: TxId)
    | Release(p: ProcId, t: TxId, k: Key)
    | DeleteImages(p: ProcId, t: TxId)
    | Finalise(p: ProcId, t: TxId)
    | Remove(t: TxId)
    | Quick(request: map<Key, Op>)
    | Crash(p: ProcId)

  function Merged(tx: Tx, k: Key, op: Op): Merge {
    Add(if k in tx.uses then Some(tx.uses[k].op.action) else None, op.action)
  }

  predicate CanAppend(tx: Tx, request: map<Key, Op>) {
    forall k <- request :: Merged(tx, k, request[k]).Hold?
  }

  function WithRequest(tx: Tx, request: map<Key, Op>): Tx {
    Tx(tx.state,
      map k | k in tx.uses.Keys + request.Keys ::
        if k in tx.uses && (k !in request || request[k].action.Get?) then tx.uses[k]
        else Use(request[k], tx.count),
      tx.count + 1)
  }

  // The items that request r writes, checks or reads and no later request does
  predicate IsFor(tx: Tx, k: Key, r: nat) { k in tx.uses && tx.uses[k].request == r }

  ghost predicate CanApply(s: State, t: TxId, r: nat)
    requires t in s.txs
  {
    forall k <- s.txs[t].uses | IsFor(s.txs[t], k, r) ::
      && k in s.rows && s.rows[k].HeldBy(t)
      && (!s.rows[k].lock.value.applied ==>
            && s.txs[t].uses[k].op.Holds(s.rows[k].value)
            && (s.rows[k].value.Some? && s.txs[t].uses[k].op.IsWrite() ==> (t, k) in s.images))
  }

  ghost function Written(s: State, t: TxId, r: nat): map<Key, Row>
    requires t in s.txs && CanApply(s, t, r)
  {
    map k <- s.rows ::
      if IsFor(s.txs[t], k, r) && s.txs[t].uses[k].op.IsWrite() && !s.rows[k].lock.value.applied then
        Row(s.txs[t].uses[k].op.Result(s.rows[k].value), Some(s.rows[k].lock.value.(applied := true)))
      else s.rows[k]
  }

  // What Protocol.dfy proves about the release of one item: a commit leaves the
  // result, and a rollback puts back the backup if the item was written.
  ghost function Unlocked(s: State, t: TxId, k: Key): Row
    requires t in s.txs && k in s.txs[t].uses && k in s.rows && s.rows[k].HeldBy(t)
  {
    var row := s.rows[k];
    if s.txs[t].state.Commits() then
      Row(if s.txs[t].uses[k].op.action.Delete? then None else row.value, None)
    else if row.lock.value.applied then
      Row(if (t, k) in s.images then s.images[(t, k)] else None, None)
    else Row(row.value, None)
  }

  // The state after a step, or None if the step is not possible now.
  ghost function Do(d: Design, s: State, step: Step): Option<State> {
    match step
    case Begin(t) =>
      if t in s.used then None
      else Some(s.(txs := s.txs[t := Tx(Active, map[], 0)], used := s.used + {t}))
    case Append(t, request) =>
      if t !in s.txs || !s.txs[t].state.Active? || !CanAppend(s.txs[t], request) || !(request.Keys <= s.rows.Keys) then None
      else Some(s.(txs := s.txs[t := WithRequest(s.txs[t], request)]))
    case Acquire(t, k) =>
      if t !in s.txs || !s.txs[t].state.Active? || k !in s.txs[t].uses || k !in s.rows || s.rows[k].lock.Some? then None
      else Some(s.(rows := s.rows[k := Row(s.rows[k].value, Some(Lock(t, false, s.rows[k].value)))]))
    case Backup(t, k) =>
      if k !in s.rows || !s.rows[k].HeldBy(t) || s.rows[k].lock.value.applied then None
      else Some(s.(images := s.images[(t, k) := s.rows[k].value]))
    case Apply(p, t, r) =>
      if t !in s.txs || r >= s.txs[t].count || !CanApply(s, t, r) then None
      else
        var seen := if d.remembersRequest then r else s.txs[t].count - 1;
        Some(s.(rows := Written(s, t, r), done := s.done + {(p, t, seen)}))
    case Commit(p, t) =>
      if t !in s.txs || !s.txs[t].state.Active? || !(forall r: nat | r < s.txs[t].count :: (p, t, r) in s.done) then None
      else Some(s.(txs := s.txs[t := s.txs[t].(state := Committing)]))
    case RollBack(t) =>
      if t !in s.txs || !s.txs[t].state.Active? then None
      else Some(s.(txs := s.txs[t := s.txs[t].(state := RollingBack)]))
    case Release(p, t, k) =>
      // An item no longer locked by the transaction needs nothing doing
      if t !in s.txs || s.txs[t].state.Active? || k !in s.txs[t].uses || k !in s.rows then None
      else Some(s.(released := s.released + {(p, t, k)},
                   rows := if s.rows[k].HeldBy(t) then s.rows[k := Unlocked(s, t, k)] else s.rows))
    case DeleteImages(p, t) =>
      if t !in s.txs || !(forall k <- s.txs[t].uses :: (p, t, k) in s.released) then None
      else Some(s.(images := map i <- s.images | i.0 != t :: s.images[i]))
    case Finalise(p, t) =>
      if t !in s.txs || s.txs[t].state.Active? || !(forall k <- s.txs[t].uses :: (p, t, k) in s.released) then None
      else Some(s.(txs := s.txs[t := s.txs[t].(state := if s.txs[t].state.Commits() then Committed else RolledBack)]))
    case Remove(t) =>
      if t !in s.txs || (d.removesFinished && !s.txs[t].state.Final()) then None
      else Some(s.(txs := s.txs - {t}))
    case Quick(request) =>
      if !(forall k <- request :: k in s.rows && s.rows[k].lock.None? && request[k].Holds(s.rows[k].value)) then None
      else Some(s.(rows := map k <- s.rows ::
        if k in request then Row(request[k].Result(s.rows[k].value), None) else s.rows[k]))
    case Crash(p) =>
      Some(s.(done := (set x <- s.done | x.0 != p), released := (set x <- s.released | x.0 != p)))
  }

  ghost predicate Init(s: State) {
    && (forall k <- s.rows :: s.rows[k].lock.None?)
    && s.txs == map[] && s.images == map[] && s.done == {} && s.released == {} && s.used == {}
  }

  // ---- What it means to be correct ------------------------------------------

  // The value of an item as far as everyone else is concerned: what it was before
  // the lock, until the transaction holding it commits.
  ghost function Committed_(s: State, k: Key): Option<int>
    requires k in s.rows
  {
    match s.rows[k].lock
    case None => s.rows[k].value
    case Some(l) =>
      if l.owner in s.txs && s.txs[l.owner].state.Commits() && k in s.txs[l.owner].uses
      then s.txs[l.owner].uses[k].op.Result(l.before)
      else l.before
  }

  // The items changed by a step, and what is done to each: everything that a
  // transaction asked for if this is what commits it, and otherwise nothing.
  function Effect(s: State, step: Step): map<Key, Op> {
    match step
    case Commit(_, t) => if t in s.txs then map k <- s.txs[t].uses :: s.txs[t].uses[k].op else map[]
    case Quick(request) => request
    case _ => map[]
  }

  // All or nothing, and as if one transaction ran after another: a step makes every
  // change of one transaction, with all of its conditions holding, or none at all.
  ghost predicate AllOrNothing(s: State, step: Step, u: State) {
    var effect := Effect(s, step);
    && u.rows.Keys == s.rows.Keys
    && (forall k <- effect :: k in s.rows && effect[k].Holds(Committed_(s, k)))
    && (forall k <- s.rows ::
          Committed_(u, k) == if k in effect then effect[k].Result(Committed_(s, k)) else Committed_(s, k))
  }

  // Every lock belongs to a transaction that is still there to release it.
  ghost predicate NoStrandedLocks(s: State) {
    forall k <- s.rows :: s.rows[k].lock.Some? ==>
      var t := s.rows[k].lock.value.owner;
      t in s.txs && !s.txs[t].state.Final() && k in s.txs[t].uses
  }

  ghost predicate Correct(d: Design, s: State, steps: seq<Step>)
    decreases |steps|
  {
    |steps| == 0 ||
    var u := Do(d, s, steps[0]);
    u.None? || (AllOrNothing(s, steps[0], u.value) && NoStrandedLocks(u.value) && Correct(d, u.value, steps[1..]))
  }

  // ---- Proof ----------------------------------------------------------------

  ghost predicate RowOk(s: State, k: Key)
    requires k in s.rows
  {
    s.rows[k].lock.Some? ==>
      var l := s.rows[k].lock.value;
      && l.owner in s.txs && !s.txs[l.owner].state.Final()
      && k in s.txs[l.owner].uses
      && ((l.owner, k) in s.images ==> s.images[(l.owner, k)] == l.before)
      && (if l.applied then
            var op := s.txs[l.owner].uses[k].op;
            op.IsWrite() && op.Holds(l.before) && s.rows[k].value == op.Result(l.before)
            && (l.before.Some? ==> (l.owner, k) in s.images)
          else s.rows[k].value == l.before)
  }

  // The request that uses an item has been applied to it.
  ghost predicate IsDone(s: State, t: TxId, k: Key)
    requires t in s.txs && k in s.txs[t].uses
  {
    && k in s.rows && s.rows[k].HeldBy(t)
    && s.txs[t].uses[k].op.Holds(s.rows[k].lock.value.before)
    && (s.txs[t].uses[k].op.IsWrite() ==> s.rows[k].lock.value.applied)
  }

  ghost predicate TxOk(s: State, t: TxId)
    requires t in s.txs
  {
    && (forall k <- s.txs[t].uses :: s.txs[t].uses[k].request < s.txs[t].count && k in s.rows)
    // While committing, every item still held has been written
    && (s.txs[t].state.Committing? ==>
          forall k <- s.txs[t].uses :: k in s.rows && s.rows[k].HeldBy(t) ==> IsDone(s, t, k))
  }

  ghost predicate Inv(s: State) {
    && s.txs.Keys <= s.used
    && (forall k <- s.rows :: RowOk(s, k))
    && (forall t <- s.txs :: TxOk(s, t))
    && (forall i <- s.images :: i.0 in s.used)
    // A transaction keeps the locks it has backups for while the outcome is open
    && (forall i <- s.images :: i.0 in s.txs && s.txs[i.0].state.Active? ==>
          i.1 in s.rows && s.rows[i.1].HeldBy(i.0))
    // What a process remembers of a request is still so while the outcome is open
    && (forall x <- s.done :: x.1 in s.used)
    && (forall x <- s.done :: x.1 in s.txs ==>
          x.2 < s.txs[x.1].count
          && (s.txs[x.1].state.Active? ==>
                forall k <- s.txs[x.1].uses :: IsFor(s.txs[x.1], k, x.2) ==> IsDone(s, x.1, k)))
    && (forall x <- s.released :: x.1 in s.used)
    && (forall x <- s.released :: x.1 in s.txs ==>
          !s.txs[x.1].state.Active? && (x.2 in s.rows ==> !s.rows[x.2].HeldBy(x.1)))
  }

  lemma AppendPreservesInv(d: Design, s: State, t: TxId, request: map<Key, Op>, u: State)
    requires Inv(s) && Do(d, s, Append(t, request)) == Some(u)
    ensures Inv(u) && AllOrNothing(s, Append(t, request), u) && NoStrandedLocks(u)
  {
    assert TxOk(s, t);
    forall k <- u.txs[t].uses
      ensures k in s.rows && u.txs[t].uses[k].request < u.txs[t].count
      // An item that has been written cannot be written again
      ensures k in s.txs[t].uses && !s.txs[t].uses[k].op.action.Get? ==> u.txs[t].uses[k] == s.txs[t].uses[k]
      ensures k in s.txs[t].uses && u.txs[t].uses[k] != s.txs[t].uses[k] ==> u.txs[t].uses[k].request == s.txs[t].count
    {
      if k in request { assert Merged(s.txs[t], k, request[k]).Hold?; }
    }
    forall k <- u.rows ensures RowOk(u, k) { assert RowOk(s, k); }
    forall x <- u.txs ensures TxOk(u, x) { assert TxOk(s, x); }
    forall x <- u.done | x.1 in u.txs && u.txs[x.1].state.Active?
      ensures forall k <- u.txs[x.1].uses :: IsFor(u.txs[x.1], k, x.2) ==> IsDone(u, x.1, k)
    {
      forall k <- u.txs[x.1].uses | IsFor(u.txs[x.1], k, x.2) ensures IsDone(u, x.1, k) {
        assert x.2 < s.txs[x.1].count;
        assert k in s.txs[x.1].uses && IsFor(s.txs[x.1], k, x.2);
        assert IsDone(s, x.1, k);
      }
    }
  }

  lemma CommitPreservesInv(d: Design, s: State, p: ProcId, t: TxId, u: State)
    requires Inv(s) && Do(d, s, Commit(p, t)) == Some(u)
    ensures Inv(u) && AllOrNothing(s, Commit(p, t), u) && NoStrandedLocks(u)
  {
    assert TxOk(s, t);
    forall k <- s.txs[t].uses ensures IsDone(s, t, k) && IsDone(u, t, k) {
      var r := s.txs[t].uses[k].request;
      assert (p, t, r) in s.done;
      assert IsFor(s.txs[t], k, r);
    }
    forall k <- u.rows ensures RowOk(u, k) { assert RowOk(s, k); }
    forall x <- u.txs ensures TxOk(u, x) { assert TxOk(s, x); }
    forall k <- s.rows
      ensures Committed_(u, k) == if k in s.txs[t].uses then s.txs[t].uses[k].op.Result(Committed_(s, k)) else Committed_(s, k)
    {
      assert RowOk(s, k);
      if k in s.txs[t].uses { assert IsDone(s, t, k); }
    }
  }

  lemma ApplyPreservesInv(d: Design, s: State, p: ProcId, t: TxId, r: nat, u: State)
    requires d.remembersRequest
    requires Inv(s) && Do(d, s, Apply(p, t, r)) == Some(u)
    ensures Inv(u) && AllOrNothing(s, Apply(p, t, r), u) && NoStrandedLocks(u)
  {
    assert TxOk(s, t);
    forall k <- u.rows
      ensures RowOk(u, k) && Committed_(u, k) == Committed_(s, k)
      ensures forall x <- s.txs :: u.rows[k].HeldBy(x) <==> s.rows[k].HeldBy(x)
      ensures s.rows[k].lock.Some? ==>
        && u.rows[k].lock.value.before == s.rows[k].lock.value.before
        && (s.rows[k].lock.value.applied ==> u.rows[k].lock.value.applied)
    {
      assert RowOk(s, k);
    }
    forall x <- s.txs, k <- s.txs[x].uses | k in s.rows && IsDone(s, x, k) ensures IsDone(u, x, k) {}
    forall x <- u.txs ensures TxOk(u, x) {
      assert TxOk(s, x);
      forall k <- u.txs[x].uses | u.txs[x].state.Committing? && k in u.rows && u.rows[k].HeldBy(x) ensures IsDone(u, x, k) {
        assert s.rows[k].HeldBy(x) && IsDone(s, x, k);
      }
    }
    forall k <- s.txs[t].uses | IsFor(s.txs[t], k, r) ensures IsDone(u, t, k) {
      assert RowOk(s, k);
    }
    forall x <- u.done | x.1 in u.txs && u.txs[x.1].state.Active?
      ensures forall k <- u.txs[x.1].uses :: IsFor(u.txs[x.1], k, x.2) ==> IsDone(u, x.1, k)
    {
      forall k <- u.txs[x.1].uses | IsFor(u.txs[x.1], k, x.2) ensures IsDone(u, x.1, k) {
        if x in s.done { assert IsDone(s, x.1, k); }
      }
    }
  }

  lemma StepPreservesInv(d: Design, s: State, step: Step, u: State)
    requires d.remembersRequest && d.removesFinished
    requires Inv(s) && Do(d, s, step) == Some(u)
    ensures Inv(u) && AllOrNothing(s, step, u) && NoStrandedLocks(u)
  {
    match step
    case Append(t, request) => AppendPreservesInv(d, s, t, request, u);
    case Commit(p, t) => CommitPreservesInv(d, s, p, t, u);
    case Apply(p, t, r) => ApplyPreservesInv(d, s, p, t, r, u);
    case Release(p, t, k) =>
      assert TxOk(s, t);
      assert RowOk(s, k);
      if s.txs[t].state.Committing? && s.rows[k].HeldBy(t) { assert IsDone(s, t, k); }
      forall j <- u.rows ensures RowOk(u, j) { assert RowOk(s, j); }
      forall x <- u.txs ensures TxOk(u, x) { assert TxOk(s, x); }
    case Finalise(p, t) =>
      assert TxOk(s, t);
      forall j <- u.rows ensures RowOk(u, j) {
        assert RowOk(s, j);
        if s.rows[j].HeldBy(t) { assert (p, t, j) in s.released; }
      }
      forall x <- u.txs ensures TxOk(u, x) { assert TxOk(s, x); }
    case _ =>
      forall j <- u.rows ensures RowOk(u, j) { assert RowOk(s, j); }
      forall x <- u.txs ensures TxOk(u, x) { if x in s.txs { assert TxOk(s, x); } }
  }

  lemma InitEstablishesInv(s: State)
    requires Init(s)
    ensures Inv(s)
  {}

  lemma RunCorrect(s: State, steps: seq<Step>)
    requires Inv(s)
    ensures Correct(Fixed, s, steps)
    decreases |steps|
  {
    if |steps| > 0 {
      var u := Do(Fixed, s, steps[0]);
      if u.Some? {
        StepPreservesInv(Fixed, s, steps[0], u.value);
        RunCorrect(u.value, steps[1..]);
      }
    }
  }

  // Main theorem: whatever the transactions do, however their steps interleave and
  // wherever processes crash, each is all or nothing and none is left locking an item.
  lemma FixedIsCorrect(s: State, steps: seq<Step>)
    requires Init(s)
    ensures Correct(Fixed, s, steps)
  {
    InitEstablishesInv(s);
    RunCorrect(s, steps);
  }

  // What a transaction reads stays true until it ends: while it holds an item, no
  // step of anything else changes that item's committed value.
  lemma HeldItemsDoNotChange(s: State, step: Step, u: State, t: TxId, k: Key)
    requires Inv(s) && Do(Fixed, s, step) == Some(u)
    requires k in s.rows && s.rows[k].HeldBy(t)
    requires !(step.Commit? && step.t == t)
    ensures k in u.rows && Committed_(u, k) == Committed_(s, k)
  {
    StepPreservesInv(Fixed, s, step, u);
  }
}
