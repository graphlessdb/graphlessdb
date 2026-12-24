include "LockDecision.dfy"

// What a committed read returns for an item, given what is known of the
// transaction that locked it.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// CommittedIsolatedGetItemService calls. Reads.dfy proves it right.
module ReadDecision {
  import opened LockDecision

  // What is known of the transaction holding the lock, which can only be looked
  // up after reading the item. By then it may have moved on, so a commit counts
  // only if it was seen before the item was read.
  datatype Holder =
    | Uncommitted           // had not committed when looked up, after the read
    | CommittedBeforeRead   // was known to have committed before the read
    | CommittedSinceRead    // had committed when looked up, perhaps since the read
    | Missing               // its row had gone

  datatype Read =
    | TheItem     // the item as read
    | Nothing     // the item does not exist
    | TheImage    // the backup taken by the transaction, or if it has gone, read again
    | ReadAgain   // read the item again

  function CommittedRead(locked: bool, applied: bool, transient: bool, holder: Holder, a: Action): Read {
    if !locked then TheItem
    else match holder
      case Missing => ReadAgain
      case CommittedSinceRead => ReadAgain
      case CommittedBeforeRead => if a.Delete? || (transient && !applied) then Nothing else TheItem
      case Uncommitted => if transient then Nothing else if applied then TheImage else TheItem
  }
}
