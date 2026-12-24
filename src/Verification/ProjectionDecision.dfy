// Which attributes a projection expression selects from an item.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// ItemProjection calls. Projections.dfy proves it right.
module ProjectionDecision {
  datatype Step = Name(name: string) | Index(index: nat)
  type Path = seq<Step>

  datatype Value<T> = Leaf(leaf: T) | Attributes(attributes: map<string, Value<T>>) | Elements(elements: seq<Value<T>>)
  datatype Result<T> = Absent | Present(value: Value<T>)

  // What is left of the paths that start with this step
  function After(paths: seq<Path>, step: Step): (r: seq<Path>)
    ensures forall p :: p in r <==> [step] + p in paths
  {
    if |paths| == 0 then []
    else
      var rest := After(paths[1..], step);
      if |paths[0]| > 0 && paths[0][0] == step then
        assert [step] + paths[0][1..] == paths[0];
        [paths[0][1..]] + rest
      else rest
  }

  // A map or list with nothing left in it is not returned. A list has no gaps.
  function Select<T>(value: Value<T>, paths: seq<Path>): Result<T>
    decreases value, 1
  {
    if [] in paths then Present(value)
    else match value
      case Leaf(_) => Absent
      case Attributes(attributes) =>
        var selected := SelectAttributes(value, paths);
        if selected == map[] then Absent else Present(Attributes(selected))
      case Elements(elements) =>
        var selected := SelectElements(value, elements, 0, paths);
        if selected == [] then Absent else Present(Elements(selected))
  }

  function SelectAttributes<T>(value: Value<T>, paths: seq<Path>): map<string, Value<T>>
    requires value.Attributes?
    decreases value, 0
  {
    var all := map name <- value.attributes :: Select(value.attributes[name], After(paths, Name(name)));
    map name <- all | all[name].Present? :: all[name].value
  }

  function SelectElements<T>(whole: Value<T>, elements: seq<Value<T>>, first: nat, paths: seq<Path>): seq<Value<T>>
    requires forall e <- elements :: e < whole
    decreases whole, 0, |elements|
  {
    if |elements| == 0 then []
    else
      assert elements[0] in elements && forall e <- elements[1..] :: e in elements;
      var head := Select(elements[0], After(paths, Index(first)));
      var tail := SelectElements(whole, elements[1..], first + 1, paths);
      if head.Present? then [head.value] + tail else tail
  }

  // The keys that have to be asked for as well, because no path is for them
  function Unselected(paths: seq<Path>, keys: seq<string>): seq<string> {
    if |keys| == 0 then []
    else (if exists p <- paths :: |p| > 0 && p[0] == Name(keys[0]) then [] else [keys[0]]) + Unselected(paths, keys[1..])
  }
}
