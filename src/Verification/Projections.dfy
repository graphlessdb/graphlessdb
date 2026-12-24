include "ProjectionDecision.dfy"

// Proof that ProjectionDecision.dfy selects what the paths name and nothing else.
module Projections {
  import opened ProjectionDecision

  // The value at a path of names
  function Lookup<T>(value: Value<T>, names: seq<string>): Result<T> {
    if |names| == 0 then Present(value)
    else if value.Attributes? && names[0] in value.attributes then Lookup(value.attributes[names[0]], names[1..])
    else Absent
  }

  function PathOf(names: seq<string>): Path {
    seq(|names|, i requires 0 <= i < |names| => Name(names[i]))
  }

  // Whatever a path names is selected as it is, if no path stops before it
  lemma SelectsWhatIsNamed<T>(value: Value<T>, paths: seq<Path>, names: seq<string>)
    requires PathOf(names) in paths
    requires Lookup(value, names).Present?
    ensures Select(value, paths).Present?
    ensures Lookup(Select(value, paths).value, names) == Lookup(value, names)
    decreases |names|
  {
    if [] !in paths {
      assert |names| > 0 by { if |names| == 0 { assert PathOf(names) == []; } }
      var name := names[0];
      assert PathOf(names) == [Name(name)] + PathOf(names[1..]);
      var rest := After(paths, Name(name));
      SelectsWhatIsNamed(value.attributes[name], rest, names[1..]);
      var selected := SelectAttributes(value, paths);
      assert name in selected && selected[name] == Select(value.attributes[name], rest).value;
    }
  }

  // Nothing is selected from an attribute that no path goes through
  lemma SelectsNothingElse<T>(value: Value<T>, paths: seq<Path>, name: string)
    requires value.Attributes? && name in SelectAttributes(value, paths)
    ensures name in value.attributes
    ensures exists p <- paths :: |p| > 0 && p[0] == Name(name)
  {
    var rest := After(paths, Name(name));
    if rest == [] {
      SelectsNothing(value.attributes[name]);
      assert false;
    }
    var p := rest[0];
    assert [Name(name)] + p in paths;
  }

  lemma SelectsNothing<T>(value: Value<T>)
    ensures Select(value, []).Absent?
    decreases value
  {
    match value
    case Leaf(_) =>
    case Attributes(attributes) =>
      forall name | name in attributes ensures Select(attributes[name], After([], Name(name))).Absent? {
        SelectsNothing(attributes[name]);
      }
      assert SelectAttributes(value, []) == map[];
    case Elements(elements) =>
      NoElements(value, elements, 0);
  }

  lemma NoElements<T>(whole: Value<T>, elements: seq<Value<T>>, first: nat)
    requires forall e <- elements :: e < whole
    ensures SelectElements(whole, elements, first, []) == []
    decreases whole, |elements|
  {
    if |elements| > 0 {
      assert elements[0] in elements && forall e <- elements[1..] :: e in elements;
      SelectsNothing(elements[0]);
      NoElements(whole, elements[1..], first + 1);
    }
  }

  // Asking for the keys as well, then removing them, returns only what was asked for
  lemma OnlyUnselectedKeysAreAdded(paths: seq<Path>, keys: seq<string>)
    ensures forall k :: k in Unselected(paths, keys) <==>
      k in keys && forall p <- paths :: |p| > 0 ==> p[0] != Name(k)
  {}
}
