include "RequestDecision.dfy"

// Proof about RequestDecision.dfy, which decides what a transaction holds each
// item for.
module Requests {
  import opened LockDecision
  import opened RequestDecision

  // Every request made of one item, in order.
  function AddAll(actions: seq<Action>): Option<Merge> {
    if |actions| == 0 then None
    else
      var next := actions[|actions| - 1];
      match AddAll(actions[..|actions| - 1])
      case None => Some(Add(None, next))
      case Some(Hold(a)) => Some(Add(Some(a), next))
      case Some(Refuse) => Some(Refuse)
  }

  // The requests other than plain reads
  function Uses(actions: seq<Action>): seq<Action> {
    if |actions| == 0 then []
    else
      var last := actions[|actions| - 1];
      Uses(actions[..|actions| - 1]) + (if last.Get? then [] else [last])
  }

  lemma OnlyUses(actions: seq<Action>)
    ensures forall a <- Uses(actions) :: !a.Get?
  {}

  // The item is held for its one write or check if there is one, else for reading.
  // Requests are refused exactly when they include two.
  lemma HeldForItsOnlyUse(actions: seq<Action>)
    requires |actions| > 0
    ensures AddAll(actions) == Some(
      if |Uses(actions)| == 0 then Hold(Get)
      else if |Uses(actions)| == 1 then Hold(Uses(actions)[0])
      else Refuse)
  {
    var earlier := actions[..|actions| - 1];
    var last := actions[|actions| - 1];
    assert Uses(actions) == if last.Get? then Uses(earlier) else Uses(earlier) + [last];
    if |earlier| > 0 {
      HeldForItsOnlyUse(earlier);
      OnlyUses(earlier);
    } else {
      assert Uses(earlier) == [];
    }
  }

  // So the order of the requests makes no difference
  lemma OrderDoesNotMatter(a: Action, b: Action)
    ensures AddAll([a, b]) == AddAll([b, a]) || (AddAll([a, b]) == Some(Refuse) && AddAll([b, a]) == Some(Refuse))
  {
    HeldForItsOnlyUse([a, b]);
    HeldForItsOnlyUse([b, a]);
    assert [a, b][..1] == [a] && [b, a][..1] == [b];
  }
}
