// What to write when a transaction releases its lock on an item.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// VersionedItemStore.ToReleaseLockTransactWriteItem calls. LockRelease.dfy and
// Protocol.dfy prove it safe.
module LockDecision {
  datatype Option<+T> = None | Some(value: T)

  datatype Action = Get | ConditionCheck | Put | Update | Delete

  // Whose transaction id is in _TxId, from the point of view of one transaction.
  datatype Owner = Us | Them

  // What a process remembers about an item after reading it (ItemTransactionState).
  datatype Snapshot = Snapshot(present: bool, lock: Option<Owner>, applied: bool, transient: bool)

  // The write sent to DynamoDB, with the condition attached to it.
  datatype Write =
    | Skip                            // nothing is sent
    | Unsupported                     // the C# throws NotSupportedException
    | CheckUnlocked                   // if no lock
    | DeleteRow(ifTransient: bool)    // if locked by us (and still transient)
    | Unlock(ifNotApplied: bool)      // if locked by us (and not applied)
    | RestoreImage(ifOurs: bool)      // unconditional when ifOurs is false

  predicate IsRead(a: Action) { a.Get? || a.ConditionCheck? }

  function GuardedRelease(a: Action, rollback: bool, s: Snapshot, hasImage: bool): (w: Write)
    // The C# relies on these, as it has no code to send the other writes
    ensures !w.CheckUnlocked?
    ensures w.RestoreImage? ==> w.ifOurs && hasImage
  {
    if s.lock != Some(Us) then Skip   // already released, or never acquired
    else if s.transient && (IsRead(a) || rollback) then DeleteRow(true)
    else if a.Delete? && !rollback then DeleteRow(false)
    else if rollback && !IsRead(a) && s.applied then
      if hasImage then RestoreImage(true) else Unsupported
    // A read that sees `applied` only happens when releasing the lock of a
    // transaction whose row is missing. There is no image, so the item is kept.
    else Unlock(rollback && !s.applied)
  }
}
