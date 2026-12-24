include "Transactions.dfy"

// Schedules showing why each safeguard in Transactions.dfy is needed, and that the
// fixed design can do its job. Each breaks or obeys the rules on two items, a and b,
// which hold 1 and 2, and which one transaction sets to 10 and 20.
module TransactionExamples {
  import opened LockDecision
  import opened Transactions

  function Set(v: int): Op { Op(Put, None, Some(v)) }

  ghost function Start(a: Key, b: Key): State
    requires a != b
  {
    State(map[a := Row(Some(1), None), b := Row(Some(2), None)], map[], map[], {}, {}, {})
  }

  // The transaction has made both requests. Only the first has been applied.
  ghost function HalfApplied(a: Key, b: Key, t: TxId): State
    requires a != b
  {
    Start(a, b).(
      rows := map[a := Row(Some(10), Some(Lock(t, true, Some(1)))), b := Row(Some(2), None)],
      txs := map[t := Tx(Active, map[a := Use(Set(10), 0), b := Use(Set(20), 1)], 2)],
      images := map[(t, a) := Some(1)],
      used := {t})
  }

  lemma HalfAppliedIsReachable(a: Key, b: Key, t: TxId, p: ProcId, d: Design) returns (s: State)
    requires a != b
    ensures s == HalfApplied(a, b, t)
    ensures var s1 := Do(d, Start(a, b), Begin(t));
            s1.Some? &&
            var s2 := Do(d, s1.value, Append(t, map[a := Set(10)]));
            s2.Some? &&
            var s3 := Do(d, s2.value, Acquire(t, a));
            s3.Some? &&
            var s4 := Do(d, s3.value, Backup(t, a));
            s4.Some? &&
            var s5 := Do(d, s4.value, Apply(p, t, 0));
            s5.Some? &&
            var s6 := Do(d, s5.value, Append(t, map[b := Set(20)]));
            s6.Some? &&
            var s7 := Do(d, s6.value, Crash(p));
            s7.Some? && s7.value == s
  {
    var s1 := Do(d, Start(a, b), Begin(t)).value;
    var s2 := Do(d, s1, Append(t, map[a := Set(10)])).value;
    assert s2.txs[t] == Tx(Active, map[a := Use(Set(10), 0)], 1);
    var s3 := Do(d, s2, Acquire(t, a)).value;
    var s4 := Do(d, s3, Backup(t, a)).value;
    assert CanApply(s4, t, 0);
    var s5 := Do(d, s4, Apply(p, t, 0)).value;
    assert s5.rows == map[a := Row(Some(10), Some(Lock(t, true, Some(1)))), b := Row(Some(2), None)];
    var s6 := Do(d, s5, Append(t, map[b := Set(20)])).value;
    assert s6.txs[t] == Tx(Active, map[a := Use(Set(10), 0), b := Use(Set(20), 1)], 2);
    s := Do(d, s6, Crash(p)).value;
    assert s.done == {} && s.released == {};
  }

  // Bug 31. This process made and applied the first request, when it was the latest.
  // Another process added the second and crashed. On applying the first again, this
  // one remembers the latest as applied, and so commits without ever writing b.
  lemma RememberingTheLatestRequestLosesAWrite(a: Key, b: Key, t: TxId, q: ProcId)
    requires a != b
    ensures var d := Fixed.(remembersRequest := false);
            var s := HalfApplied(a, b, t);
            var s1 := Do(d, s.(done := {(q, t, 0)}), Apply(q, t, 0));
            s1.Some? &&
            var s2 := Do(d, s1.value, Commit(q, t));
            s2.Some? &&
            !AllOrNothing(s1.value, Commit(q, t), s2.value)
  {
    var d := Fixed.(remembersRequest := false);
    var s := HalfApplied(a, b, t).(done := {(q, t, 0)});
    assert CanApply(s, t, 0);
    var s1 := Do(d, s, Apply(q, t, 0)).value;
    assert s1.rows == s.rows;
    assert s1.done == {(q, t, 0), (q, t, 1)};
    var s2 := Do(d, s1, Commit(q, t)).value;
    assert Effect(s1, Commit(q, t))[b] == Set(20);
    assert Committed_(s2, b) == Some(2);
  }

  // Removing a transaction before it has finished leaves its locks behind.
  lemma RemovingUnfinishedStrandsLocks(a: Key, b: Key, t: TxId)
    requires a != b
    ensures var s1 := Do(Fixed.(removesFinished := false), HalfApplied(a, b, t), Remove(t));
      s1.Some? && !NoStrandedLocks(s1.value)
  {
    var u := Do(Fixed.(removesFinished := false), HalfApplied(a, b, t), Remove(t)).value;
    assert u.rows[a].lock.Some? && t !in u.txs;
  }

  // Another process can take over from there, commit, and release both items.
  lemma FixedCanCommit(a: Key, b: Key, t: TxId, q: ProcId)
    requires a != b
    ensures var s1 := Do(Fixed, HalfApplied(a, b, t), Apply(q, t, 0));
            s1.Some? &&
            var s2 := Do(Fixed, s1.value, Acquire(t, b));
            s2.Some? &&
            var s3 := Do(Fixed, s2.value, Backup(t, b));
            s3.Some? &&
            var s4 := Do(Fixed, s3.value, Apply(q, t, 1));
            s4.Some? &&
            var s5 := Do(Fixed, s4.value, Commit(q, t));
            s5.Some? &&
            var s6 := Do(Fixed, s5.value, Release(q, t, a));
            s6.Some? &&
            var s7 := Do(Fixed, s6.value, Release(q, t, b));
            s7.Some? &&
            var s8 := Do(Fixed, s7.value, Finalise(q, t));
            s8.Some? &&
            var s9 := Do(Fixed, s8.value, Remove(t));
            s9.Some? &&
            s9.value.rows == map[a := Row(Some(10), None), b := Row(Some(20), None)]
  {
    var s := HalfApplied(a, b, t);
    assert CanApply(s, t, 0);
    var s1 := Do(Fixed, s, Apply(q, t, 0)).value;
    assert s1.rows == s.rows;
    var s2 := Do(Fixed, s1, Acquire(t, b)).value;
    var s3 := Do(Fixed, s2, Backup(t, b)).value;
    assert CanApply(s3, t, 1);
    var s4 := Do(Fixed, s3, Apply(q, t, 1)).value;
    assert s4.rows == map[a := Row(Some(10), Some(Lock(t, true, Some(1)))), b := Row(Some(20), Some(Lock(t, true, Some(2))))];
    assert s4.done == {(q, t, 0), (q, t, 1)};
    var s5 := Do(Fixed, s4, Commit(q, t)).value;
    var s6 := Do(Fixed, s5, Release(q, t, a)).value;
    var s7 := Do(Fixed, s6, Release(q, t, b)).value;
    var s8 := Do(Fixed, s7, Finalise(q, t)).value;
    assert s8.txs[t].state == Committed;
  }
}
