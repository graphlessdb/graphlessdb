// Trees, as ImmutableTreeExtensions makes them, and batches.
//
//   AddNodeIsATree, AddEdgeIsATree, AddSubTreeIsATree: what is made is a tree, with one root
//   RefusedEdgesMakeCycles: an edge is refused for good reason
//   NewKeysAreATree: giving nodes other keys changes nothing else, so a query can be zipped with itself
//   WalkIsExact: a walk ends, and visits each node below its start exactly once
//   FindIsExact: a search finds a node if there is one
//   BatchesAreExact: batches together have every item in order, and none is empty or too large
include "CollectionDecision.dfy"

module Trees {
  import opened CollectionDecision

  // parents and children say the same in both directions, as ByOutKey and ByInKey do
  datatype Tree<K(==), V> = Tree(nodes: map<K, V>, parents: map<K, K>, children: map<K, seq<K>>)

  function Children<K, V>(t: Tree<K, V>, k: K): seq<K> {
    if k in t.children then t.children[k] else []
  }

  ghost predicate NoneTwice<T>(s: seq<T>) {
    forall i, j :: 0 <= i < j < |s| ==> s[i] != s[j]
  }

  ghost predicate IsLinked<K(!new), V>(t: Tree<K, V>) {
    && (forall c :: c in t.parents ==> c in t.nodes && t.parents[c] in t.nodes)
    && (forall p, c :: c in Children(t, p) <==> c in t.parents && t.parents[c] == p)
    && (forall p :: NoneTwice(Children(t, p)))
  }

  // Every node is deeper than its parent, so there are no cycles
  ghost predicate IsDepth<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>) {
    && t.nodes.Keys <= depth.Keys
    && forall c :: c in t.parents ==> c in depth && t.parents[c] in depth && depth[t.parents[c]] < depth[c]
  }

  // Any number of trees side by side, as when the nodes have been added and the edges have not
  ghost predicate IsForest<K(!new), V>(t: Tree<K, V>) {
    IsLinked(t) && exists depth :: IsDepth(t, depth)
  }

  ghost function Roots<K(!new), V>(t: Tree<K, V>): set<K> {
    t.nodes.Keys - t.parents.Keys
  }

  // GetRootKey finds exactly one
  ghost predicate IsTree<K(!new), V>(t: Tree<K, V>, root: K) {
    IsForest(t) && Roots(t) == {root}
  }

  // Is a the node k, or above it? The walk that AddEdge does.
  ghost predicate IsAbove<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, a: K, k: K)
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes
    decreases depth[k]
  {
    k == a || (k in t.parents && IsAbove(t, depth, a, t.parents[k]))
  }

  // ---- Making trees

  function Single<K, V>(k: K, v: V): Tree<K, V> {
    Tree(map[k := v], map[], map[])
  }

  lemma SingleIsATree<K(!new), V>(k: K, v: V)
    ensures IsTree(Single(k, v), k)
  {
    assert IsDepth(Single(k, v), map[k := 0]);
  }

  function AddNode<K, V>(t: Tree<K, V>, k: K, v: V): Tree<K, V>
    requires k !in t.nodes
  {
    t.(nodes := t.nodes[k := v])
  }

  lemma AddNodeIsAForest<K(!new), V>(t: Tree<K, V>, k: K, v: V)
    requires IsForest(t) && k !in t.nodes
    ensures IsForest(AddNode(t, k, v))
    ensures Roots(AddNode(t, k, v)) == Roots(t) + {k}
  {
    var depth :| IsDepth(t, depth);
    var depth' := map n | n in t.nodes.Keys + {k} :: if n in t.nodes then depth[n] else 0;
    assert IsDepth(AddNode(t, k, v), depth');
    forall p, c ensures c in Children(AddNode(t, k, v), p) <==> c in t.parents && t.parents[c] == p {
      assert Children(AddNode(t, k, v), p) == Children(t, p);
    }
    forall p ensures NoneTwice(Children(AddNode(t, k, v), p)) {
      assert Children(AddNode(t, k, v), p) == Children(t, p);
    }
    if k in t.parents { assert k in t.nodes; }
  }

  function WithEdge<K, V>(t: Tree<K, V>, child: K, parent: K): Tree<K, V> {
    t.(parents := t.parents[child := parent], children := t.children[parent := Children(t, parent) + [child]])
  }

  ghost function EdgeStepOf<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, child: K, parent: K): EdgeStep
    requires IsLinked(t) && IsDepth(t, depth)
  {
    NextEdgeStep(parent in t.nodes, child in t.nodes, child in t.parents, parent in t.nodes && IsAbove(t, depth, child, parent))
  }

  lemma AddEdgeIsAForest<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, child: K, parent: K)
    requires IsLinked(t) && IsDepth(t, depth)
    requires EdgeStepOf(t, depth, child, parent) == AddEdge
    ensures IsForest(WithEdge(t, child, parent))
    ensures Roots(WithEdge(t, child, parent)) == Roots(t) - {child}
  {
    var t' := WithEdge(t, child, parent);
    forall p ensures Children(t', p) == (if p == parent then Children(t, p) + [child] else Children(t, p)) {}
    forall p, c ensures c in Children(t', p) <==> c in t'.parents && t'.parents[c] == p {
      if c == child {
        assert c !in Children(t, p);
      }
    }
    forall p ensures NoneTwice(Children(t', p)) {
      assert child !in Children(t, p);
      assert NoneTwice(Children(t, p));
    }
    assert IsLinked(t');

    // Move the child, and everything below it, to below the parent
    var depth' := map n | n in t.nodes ::
      if IsAbove(t, depth, child, n) then depth[n] + depth[parent] + 1 else depth[n];
    forall c | c in t'.parents ensures depth'[t'.parents[c]] < depth'[c] {
      if c != child {
        assert IsAbove(t, depth, child, c) <==> IsAbove(t, depth, child, t.parents[c]);
      }
    }
    assert IsDepth(t', depth');
  }

  // An edge that is refused as a cycle is one
  lemma RefusedEdgesMakeCycles<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, child: K, parent: K)
    requires IsLinked(t) && IsDepth(t, depth)
    requires EdgeStepOf(t, depth, child, parent) == MakesACycle
    ensures !IsForest(WithEdge(t, child, parent))
  {
    var t' := WithEdge(t, child, parent);
    if IsForest(t') {
      var depth' :| IsDepth(t', depth');
      AboveIsLessDeep(t, depth, t', depth', child, parent);
      assert t'.parents[child] == parent;
    }
  }

  lemma AboveIsLessDeep<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, t': Tree<K, V>, depth': map<K, nat>, a: K, k: K)
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes && IsAbove(t, depth, a, k)
    requires t'.nodes == t.nodes && IsDepth(t', depth')
    requires forall c :: c in t.parents ==> c in t'.parents && t'.parents[c] == t.parents[c]
    ensures a in depth' && k in depth' && depth'[a] <= depth'[k]
    decreases depth[k]
  {
    if k != a {
      AboveIsLessDeep(t, depth, t', depth', a, t.parents[k]);
    }
  }

  // What the query builder does: put a new node above the root
  lemma AddParentIsATree<K(!new), V>(t: Tree<K, V>, root: K, k: K, v: V)
    requires IsTree(t, root) && k !in t.nodes
    ensures IsTree(WithEdge(AddNode(t, k, v), root, k), k)
  {
    AddNodeIsAForest(t, k, v);
    var t' := AddNode(t, k, v);
    var depth :| IsDepth(t', depth);
    assert root in Roots(t);
    if k in t'.parents { assert k in t.nodes; }
    AddEdgeIsAForest(t', depth, root, k);
  }

  function Join<K, V>(t: Tree<K, V>, other: Tree<K, V>): Tree<K, V> {
    Tree(t.nodes + other.nodes, t.parents + other.parents, t.children + other.children)
  }

  lemma JoinIsAForest<K(!new), V>(t: Tree<K, V>, other: Tree<K, V>)
    requires IsForest(t) && IsForest(other) && t.nodes.Keys !! other.nodes.Keys
    ensures IsForest(Join(t, other).(children := JoinedChildren(t, other)))
    ensures Roots(Join(t, other)) == Roots(t) + Roots(other)
  {
    var t' := Join(t, other).(children := JoinedChildren(t, other));
    var d1 :| IsDepth(t, d1);
    var d2 :| IsDepth(other, d2);
    var depth := map n | n in t'.nodes :: if n in t.nodes then d1[n] else d2[n];
    assert IsDepth(t', depth);
    forall p ensures Children(t', p) == (if p in t.nodes then Children(t, p) else Children(other, p)) {
      ChildrenOfNodesOnly(t, p);
      ChildrenOfNodesOnly(other, p);
    }
    forall p, c ensures c in Children(t', p) <==> c in t'.parents && t'.parents[c] == p {}
    forall p ensures NoneTwice(Children(t', p)) {}
  }

  lemma ChildrenOfNodesOnly<K(!new), V>(t: Tree<K, V>, p: K)
    requires IsLinked(t)
    ensures p !in t.nodes ==> Children(t, p) == []
  {
    if p !in t.nodes && Children(t, p) != [] {
      var c := Children(t, p)[0];
      assert c in Children(t, p);
      assert c in t.parents && t.parents[c] == p;
    }
  }

  function JoinedChildren<K, V>(t: Tree<K, V>, other: Tree<K, V>): map<K, seq<K>> {
    map p | p in t.children.Keys + other.children.Keys :: if p in t.nodes then Children(t, p) else Children(other, p)
  }

  function AddSubTree<K, V>(t: Tree<K, V>, key: K, other: Tree<K, V>, root: K): Tree<K, V> {
    WithEdge(Join(t, other).(children := JoinedChildren(t, other)), root, key)
  }

  // The second half of a zip
  lemma AddSubTreeIsATree<K(!new), V>(t: Tree<K, V>, top: K, key: K, other: Tree<K, V>, root: K)
    requires IsTree(t, top) && IsTree(other, root)
    requires key in t.nodes && t.nodes.Keys !! other.nodes.Keys
    ensures IsTree(AddSubTree(t, key, other, root), top)
  {
    JoinIsAForest(t, other);
    var t' := Join(t, other).(children := JoinedChildren(t, other));
    var depth :| IsDepth(t', depth);
    assert root in Roots(other) && top in Roots(t);
    NotAboveInTheOther(t, other, depth, root, key);
    AddEdgeIsAForest(t', depth, root, key);
    assert Roots(t') == {top, root};
  }

  lemma NotAboveInTheOther<K(!new), V>(t: Tree<K, V>, other: Tree<K, V>, depth: map<K, nat>, a: K, k: K)
    requires IsLinked(t) && IsLinked(other) && t.nodes.Keys !! other.nodes.Keys
    requires var t' := Join(t, other).(children := JoinedChildren(t, other)); IsLinked(t') && IsDepth(t', depth)
    requires a in other.nodes && k in t.nodes
    ensures !IsAbove(Join(t, other).(children := JoinedChildren(t, other)), depth, a, k)
    decreases depth[k]
  {
    var t' := Join(t, other).(children := JoinedChildren(t, other));
    assert k !in other.nodes && k !in other.parents;
    assert k != a;
    if k in t'.parents {
      assert k in t.parents && t'.parents[k] == t.parents[k] && t.parents[k] in t.nodes;
      NotAboveInTheOther(t, other, depth, a, t.parents[k]);
    }
  }

  // ---- Other keys

  ghost predicate AreDifferent<K(!new), V>(t: Tree<K, V>, f: K -> K) {
    forall a, b :: a in t.nodes && b in t.nodes && f(a) == f(b) ==> a == b
  }

  // t' is t with other keys, and nothing else is different: not even the order of the children
  ghost predicate HasNewKeys<K(!new), V>(t: Tree<K, V>, f: K -> K, t': Tree<K, V>) {
    && (forall k :: k in t.nodes ==> f(k) in t'.nodes && t'.nodes[f(k)] == t.nodes[k])
    && (forall k' :: k' in t'.nodes ==> exists k :: k in t.nodes && f(k) == k')
    && (forall k :: k in t.parents ==> f(k) in t'.parents && t'.parents[f(k)] == f(t.parents[k]))
    && (forall k' :: k' in t'.parents ==> exists k :: k in t.parents && f(k) == k')
    && (forall k :: k in t.nodes ==> |Children(t', f(k))| == |Children(t, k)|)
    && (forall k, i :: k in t.nodes && 0 <= i < |Children(t, k)| ==> Children(t', f(k))[i] == f(Children(t, k)[i]))
    && (forall k' :: k' !in t'.nodes ==> Children(t', k') == [])
  }

  lemma NewKeysAreATree<K(!new), V>(t: Tree<K, V>, root: K, f: K -> K, t': Tree<K, V>)
    requires IsTree(t, root) && AreDifferent(t, f) && HasNewKeys(t, f, t')
    ensures IsTree(t', f(root))
  {
    assert root in Roots(t);
    forall k | k in t.nodes ensures f(k) in t'.parents <==> k in t.parents {
      if f(k) in t'.parents {
        var o :| o in t.parents && f(o) == f(k);
        assert o in t.nodes;
      }
    }
    forall p, c ensures c in Children(t', p) <==> c in t'.parents && t'.parents[c] == p {
      if c in Children(t', p) {
        var i :| 0 <= i < |Children(t', p)| && Children(t', p)[i] == c;
        var k :| k in t.nodes && f(k) == p;
        assert Children(t, k)[i] in Children(t, k);
      }
      if c in t'.parents && t'.parents[c] == p {
        var k :| k in t.parents && f(k) == c;
        assert k in Children(t, t.parents[k]);
        var i :| 0 <= i < |Children(t, t.parents[k])| && Children(t, t.parents[k])[i] == k;
        assert Children(t', p)[i] == c;
      }
    }
    forall p ensures NoneTwice(Children(t', p)) {
      if p in t'.nodes {
        var k :| k in t.nodes && f(k) == p;
        assert NoneTwice(Children(t, k));
        forall i | 0 <= i < |Children(t, k)| ensures Children(t, k)[i] in t.nodes {
          assert Children(t, k)[i] in Children(t, k);
        }
      }
    }
    forall c | c in t'.parents ensures c in t'.nodes && t'.parents[c] in t'.nodes {
      var k :| k in t.parents && f(k) == c;
    }
    assert IsLinked(t');

    var depth :| IsDepth(t, depth);
    var depth' := map k' | k' in t'.nodes :: var k :| k in t.nodes && f(k) == k'; depth[k];
    forall k | k in t.nodes ensures depth'[f(k)] == depth[k] {}
    forall c | c in t'.parents ensures depth'[t'.parents[c]] < depth'[c] {
      var k :| k in t.parents && f(k) == c;
    }
    assert IsDepth(t', depth');

    forall k' ensures k' in Roots(t') <==> k' == f(root) {
      if k' in Roots(t') {
        var k :| k in t.nodes && f(k) == k';
        assert k in Roots(t);
      }
    }
  }

  // ---- Reading trees

  ghost function Below<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, a: K): set<K>
    requires IsLinked(t) && IsDepth(t, depth)
  {
    set n | n in t.nodes && IsAbove(t, depth, a, n)
  }

  lemma ChildIsBelow<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, p: K, c: K)
    requires IsLinked(t) && IsDepth(t, depth) && c in Children(t, p)
    ensures c in t.nodes && Below(t, depth, c) < Below(t, depth, p)
    ensures p !in Below(t, depth, c)
  {
    forall n | n in Below(t, depth, c) ensures n in Below(t, depth, p) && depth[n] >= depth[c] {
      AboveIsAbove(t, depth, p, c, n);
    }
    assert c in t.parents && t.parents[c] == p;
    assert p in t.nodes && IsAbove(t, depth, p, p);
    assert p in Below(t, depth, p);
  }

  lemma AboveIsAbove<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, p: K, c: K, n: K)
    requires IsLinked(t) && IsDepth(t, depth) && c in t.parents && t.parents[c] == p
    requires n in t.nodes && IsAbove(t, depth, c, n)
    ensures IsAbove(t, depth, p, n) && depth[n] >= depth[c]
    decreases depth[n]
  {
    if n == c {
      assert IsAbove(t, depth, p, p);
    } else {
      AboveIsAbove(t, depth, p, c, t.parents[n]);
    }
  }

  // GetSubTree and TryFind go to a node, then to those below each child in turn
  ghost function Walk<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K): seq<K>
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes
    decreases |Below(t, depth, k)|, 1, 0
  {
    [k] + WalkChildren(t, depth, k, 0)
  }

  ghost function WalkChildren<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K, i: nat): seq<K>
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes && i <= |Children(t, k)|
    decreases |Below(t, depth, k)|, 0, |Children(t, k)| - i
  {
    if i == |Children(t, k)| then []
    else
      var c := Children(t, k)[i];
      assert c in Children(t, k);
      ChildIsBelow(t, depth, k, c);
      SmallerSet(Below(t, depth, c), Below(t, depth, k));
      Walk(t, depth, c) + WalkChildren(t, depth, k, i + 1)
  }

  lemma SmallerSet<T>(a: set<T>, b: set<T>)
    requires a < b
    ensures |a| < |b|
  {
    assert b == a + (b - a);
    assert |b - a| > 0;
  }

  lemma WalkIsExact<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K)
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes
    ensures forall n :: n in Walk(t, depth, k) <==> n in Below(t, depth, k)
    ensures NoneTwice(Walk(t, depth, k))
    decreases |Below(t, depth, k)|, 1, 0
  {
    WalkChildrenIsExact(t, depth, k, 0);
    forall n ensures n in Walk(t, depth, k) <==> n in Below(t, depth, k) {
      if n in Below(t, depth, k) && n != k {
        BelowAChild(t, depth, k, n);
      }
    }
    if k in WalkChildren(t, depth, k, 0) {
      assert exists i :: 0 <= i < |Children(t, k)| && k in Below(t, depth, Children(t, k)[i]);
      var i :| 0 <= i < |Children(t, k)| && k in Below(t, depth, Children(t, k)[i]);
      assert Children(t, k)[i] in Children(t, k);
      ChildIsBelow(t, depth, k, Children(t, k)[i]);
    }
  }

  lemma WalkChildrenIsExact<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K, i: nat)
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes && i <= |Children(t, k)|
    ensures forall n :: n in WalkChildren(t, depth, k, i) <==> exists j :: i <= j < |Children(t, k)| && n in Below(t, depth, Children(t, k)[j])
    ensures NoneTwice(WalkChildren(t, depth, k, i))
    ensures forall n :: n in WalkChildren(t, depth, k, i) ==> n in Below(t, depth, k)
    decreases |Below(t, depth, k)|, 0, |Children(t, k)| - i
  {
    if i < |Children(t, k)| {
      var c := Children(t, k)[i];
      assert c in Children(t, k);
      ChildIsBelow(t, depth, k, c);
      SmallerSet(Below(t, depth, c), Below(t, depth, k));
      WalkIsExact(t, depth, c);
      WalkChildrenIsExact(t, depth, k, i + 1);
      var first, rest := Walk(t, depth, c), WalkChildren(t, depth, k, i + 1);
      forall n | n in first ensures n !in rest {
        if n in rest {
          var j :| i + 1 <= j < |Children(t, k)| && n in Below(t, depth, Children(t, k)[j]);
          var other := Children(t, k)[j];
          assert NoneTwice(Children(t, k));
          assert other in Children(t, k);
          OneChildIsAbove(t, depth, k, c, other, n);
        }
      }
      BothNoneTwice(first, rest);
      forall n ensures n in first + rest <==> exists j :: i <= j < |Children(t, k)| && n in Below(t, depth, Children(t, k)[j]) {
        if n in first { assert n in Below(t, depth, Children(t, k)[i]); }
      }
    }
  }

  lemma BothNoneTwice<T>(a: seq<T>, b: seq<T>)
    requires NoneTwice(a) && NoneTwice(b) && forall x :: x in a ==> x !in b
    ensures NoneTwice(a + b)
  {
    var s := a + b;
    forall i, j | 0 <= i < j < |s| ensures s[i] != s[j] {
      if i < |a| <= j {
        assert s[i] in a && s[j] in b;
      } else if |a| <= i {
        assert s[i] == b[i - |a|] && s[j] == b[j - |a|];
      }
    }
  }

  lemma BelowAChild<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K, n: K)
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes
    requires n in t.nodes && n != k && IsAbove(t, depth, k, n)
    ensures exists j :: 0 <= j < |Children(t, k)| && n in Below(t, depth, Children(t, k)[j])
    decreases depth[n]
  {
    var p := t.parents[n];
    if p == k {
      assert n in Children(t, k);
      var j :| 0 <= j < |Children(t, k)| && Children(t, k)[j] == n;
      assert n in Below(t, depth, Children(t, k)[j]);
    } else {
      BelowAChild(t, depth, k, p);
      var j :| 0 <= j < |Children(t, k)| && p in Below(t, depth, Children(t, k)[j]);
      assert n in Below(t, depth, Children(t, k)[j]);
    }
  }

  lemma OneChildIsAbove<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K, a: K, b: K, n: K)
    requires IsLinked(t) && IsDepth(t, depth) && a in Children(t, k) && b in Children(t, k)
    requires n in t.nodes && IsAbove(t, depth, a, n) && IsAbove(t, depth, b, n)
    ensures a == b
    decreases depth[n]
  {
    if n == a && n != b {
      AboveIsAbove(t, depth, k, b, k);
    } else if n == b && n != a {
      AboveIsAbove(t, depth, k, a, k);
    } else if n != a {
      OneChildIsAbove(t, depth, k, a, b, t.parents[n]);
    }
  }

  datatype Option<T> = None | Some(value: T)

  function First<T>(s: seq<T>, f: T -> bool): Option<T> {
    if s == [] then None else if f(s[0]) then Some(s[0]) else First(s[1..], f)
  }

  lemma FirstIsExact<T(!new)>(s: seq<T>, f: T -> bool)
    ensures First(s, f).None? <==> forall x :: x in s ==> !f(x)
    ensures First(s, f).Some? ==> First(s, f).value in s && f(First(s, f).value)
  {
    if s != [] {
      FirstIsExact(s[1..], f);
      assert forall x :: x in s <==> x == s[0] || x in s[1..];
      assert s[0] in s;
    }
  }

  lemma FindIsExact<K(!new), V>(t: Tree<K, V>, depth: map<K, nat>, k: K, f: K -> bool)
    requires IsLinked(t) && IsDepth(t, depth) && k in t.nodes
    ensures var found := First(Walk(t, depth, k), f);
            && (found.Some? <==> exists n :: n in Below(t, depth, k) && f(n))
            && (found.Some? ==> found.value in Below(t, depth, k) && f(found.value))
  {
    WalkIsExact(t, depth, k);
    FirstIsExact(Walk(t, depth, k), f);
  }

  // ---- Batches

  function Batches<T>(items: seq<T>, size: int, batch: seq<T>): seq<seq<T>> {
    if items == [] then if batch == [] then [] else [batch]
    else
      var full := batch + [items[0]];
      if IsBatchFull(|full|, size) then [full] + Batches(items[1..], size, []) else Batches(items[1..], size, full)
  }

  function Flatten<T>(batches: seq<seq<T>>): seq<T> {
    if batches == [] then [] else batches[0] + Flatten(batches[1..])
  }

  // Every batch is full, except perhaps the last, which is not empty
  ghost predicate AreFull<T>(batches: seq<seq<T>>, size: int) {
    batches != [] ==>
      && (if |batches| == 1 then 0 < |batches[0]| <= size else |batches[0]| == size)
      && AreFull(batches[1..], size)
  }

  lemma BatchesAreExact<T>(items: seq<T>, size: int, batch: seq<T>)
    requires size > 0 && |batch| < size
    ensures Flatten(Batches(items, size, batch)) == batch + items
    ensures AreFull(Batches(items, size, batch), size)
  {
    if items == [] {
      assert batch != [] ==> Flatten([batch]) == batch;
    } else {
      var full := batch + [items[0]];
      assert batch + items == full + items[1..];
      if IsBatchFull(|full|, size) {
        BatchesAreExact(items[1..], size, []);
        AddBatch(full, Batches(items[1..], size, []), size);
      } else {
        BatchesAreExact(items[1..], size, full);
      }
    }
  }

  lemma AddBatch<T>(batch: seq<T>, rest: seq<seq<T>>, size: int)
    requires 0 < |batch| == size && AreFull(rest, size)
    ensures Flatten([batch] + rest) == batch + Flatten(rest)
    ensures AreFull([batch] + rest, size)
  {
    assert ([batch] + rest)[1..] == rest;
  }
}
