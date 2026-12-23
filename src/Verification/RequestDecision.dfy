include "LockDecision.dfy"

// What a transaction holds each item for, given the requests it has made.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// RequestService calls. Requests.dfy proves it right.
module RequestDecision {
  import opened LockDecision

  datatype Merge =
    | Hold(action: Action)  // hold the item for this
    | Refuse                // the request cannot be added to the transaction

  // The transaction already holds an item (or not), and makes another request of
  // it. An item is written or checked at most once, so that whether that has been
  // done can be told from the item alone. It can be read any number of times.
  function Add(held: Option<Action>, next: Action): Merge {
    if held.None? then Hold(next)
    else if next.Get? then Hold(held.value)
    else if held.value.Get? then Hold(next)
    else Refuse
  }
}
