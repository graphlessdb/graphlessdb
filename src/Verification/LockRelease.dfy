include "LockDecision.dfy"

// Properties of the decision made when a transaction releases its lock.
//
// `GuardedRelease`, in LockDecision.dfy, is the decision, and is the code that
// ships. `OriginalRelease` is the logic it replaced, kept to show what was wrong.
//
// `Main` prints the decision for every possible input. LockReleaseConformanceTests
// uses the table to check the C# around the decision, which converts the item's
// state to a Snapshot, and the decision to a DynamoDB request.
module LockRelease {
  import opened LockDecision

  // A stored item. The user's attributes are abstracted to a single integer.
  // A transient item is a placeholder row, created only to hold a lock on a key
  // that did not exist, so its value is None until a write is applied.
  datatype Item = Item(value: Option<int>, lock: Option<Owner>, applied: bool, transient: bool) {
    predicate Exists() { value.Some? || lock.Some? }

    predicate Valid() {
      && (lock.None? ==> !applied && !transient)
      && (lock.Some? && value.None? ==> transient)
    }

    predicate Ours() { lock == Some(Us) }
  }

  const Absent := Item(None, None, false, false)

  function Observe(i: Item): Snapshot {
    Snapshot(i.Exists(), i.lock, i.applied, i.transient)
  }

  function OriginalRelease(a: Action, rollback: bool, s: Snapshot, hasImage: bool): Write {
    if s.transient && (IsRead(a) || rollback) then DeleteRow(true)
    else if a.Delete? && !rollback && !s.present then Skip
    else if a.Delete? && !rollback then DeleteRow(false)
    else if rollback && s.lock.None? then CheckUnlocked
    else if rollback && !IsRead(a) && s.applied && !hasImage then Unsupported
    else if rollback && !IsRead(a) && s.applied then RestoreImage(false)
    else if !rollback && s.lock.None? then Skip
    else Unlock(false)
  }

  // DynamoDB's atomic conditional write. None means the condition failed.
  function Execute(w: Write, i: Item, image: Option<int>): Option<Item> {
    match w
    case Skip => Some(i)
    case Unsupported => None
    case CheckUnlocked => if i.lock.None? then Some(i) else None
    case DeleteRow(ifTransient) =>
      if i.Ours() && (ifTransient ==> i.transient) then Some(Absent) else None
    case Unlock(ifNotApplied) =>
      if i.Ours() && (ifNotApplied ==> !i.applied) then Some(Item(i.value, None, false, false)) else None
    case RestoreImage(ifOurs) =>
      if image.Some? && (ifOurs ==> i.Ours()) then Some(Item(image, None, false, false)) else None
  }

  // However stale the snapshot is, a guarded release never alters an item that
  // another transaction owns, or that nobody owns.
  lemma GuardedReleaseOnlyTouchesOwnItems(
    a: Action, rollback: bool, s: Snapshot, image: Option<int>, i: Item)
    ensures var r := Execute(GuardedRelease(a, rollback, s, image.Some?), i, image);
            r.Some? && r.value != i ==> i.Ours()
  {}

  // The original release did not have that property.
  lemma OriginalReleaseCanOverwriteOthers()
    ensures exists a, s, image: Option<int>, i: Item ::
              && i.Valid() && !i.Ours()
              && var r := Execute(OriginalRelease(a, true, s, image.Some?), i, image);
              && r.Some? && r.value != i
  {
    var s := Snapshot(true, Some(Us), true, false);
    var i := Item(Some(3), None, false, false);
    var image := Some(1);
    var r := Execute(OriginalRelease(Put, true, s, image.Some?), i, image);
    assert i.Valid() && !i.Ours() && r.Some? && r.value != i;
  }

  // Commits were always safe: every write was conditional on owning the lock.
  lemma OriginalCommitOnlyTouchesOwnItems(a: Action, s: Snapshot, i: Item)
    ensures var r := Execute(OriginalRelease(a, false, s, false), i, None);
            r.Some? && r.value != i ==> i.Ours()
  {}

  method Main() {
    print "action,rollback,exists,lock,applied,transient,hasImage,write\n";
    var actions := [Get, ConditionCheck, Put, Update, Delete];
    var bools := [false, true];
    var locks := [None, Some(Us), Some(Them)];
    for a := 0 to |actions| {
      for r := 0 to 2 {
        for e := 0 to 2 {
          for l := 0 to 3 {
            for p := 0 to 2 {
              for t := 0 to 2 {
                for m := 0 to 2 {
                  var w := GuardedRelease(
                    actions[a], bools[r], Snapshot(bools[e], locks[l], bools[p], bools[t]), bools[m]);
                  print ActionName(actions[a]), ",", bools[r], ",", bools[e], ",", LockName(locks[l]), ",",
                        bools[p], ",", bools[t], ",", bools[m], ",", WriteName(w), "\n";
                }
              }
            }
          }
        }
      }
    }
  }

  function ActionName(a: Action): string {
    match a
    case Get => "Get"
    case ConditionCheck => "ConditionCheck"
    case Put => "Put"
    case Update => "Update"
    case Delete => "Delete"
  }

  function LockName(l: Option<Owner>): string {
    if l.None? then "None" else if l.value.Us? then "Us" else "Them"
  }

  function WriteName(w: Write): string {
    match w
    case Skip => "Skip"
    case Unsupported => "Unsupported"
    case CheckUnlocked => "CheckUnlocked"
    case DeleteRow(t) => if t then "DeleteRowIfOursAndTransient" else "DeleteRowIfOurs"
    case Unlock(n) => if n then "UnlockIfOursAndNotApplied" else "UnlockIfOurs"
    case RestoreImage(o) => if o then "RestoreImageIfOurs" else "RestoreImageUnconditionally"
  }
}
