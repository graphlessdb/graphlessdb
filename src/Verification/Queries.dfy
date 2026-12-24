include "QueryDecision.dfy"

// What a query means, and why reading it in pages gives that.
//
// A query is a tree. Each part is a list of items made from the lists of its children, and Read says which:
// all of it, or what is left from a cursor. It goes on from a cursor as QuerySources does, by asking the children to
// go on from the cursors that are inside it, so nothing has to be remembered between pages.
//
// Every kind of query keeps four promises (Good), so they hold for queries nested to any depth:
//   - going on at an item starts with that item
//   - going on after or at an item gives everything that was still to come, or it has been returned already
//   - each step makes progress, so the pages end
//   - nothing is returned that does not belong
//
// Assumes that the graph does not change between the pages. Rows are read whole and in order (GraphPages.dfy).
module Queries {
  import opened QueryDecision

  // The value of an item is a node or an edge
  type V(==,!new)

  datatype Option<T> = None | Some(value: T)

  datatype Cursor =
    | Row(row: V)
    | EdgeRow(edge: V, node: Cursor)
    | End(index: int, edgeCursor: Cursor)
    | Mark(item: Cursor)
    | Taken(side: int, first: Option<Cursor>, second: Option<Cursor>)

  datatype Item = Item(cursor: Cursor, value: V)

  datatype Start = Beginning | After(cursor: Cursor) | At(cursor: Cursor)

  datatype Query =
    | Rows(rows: seq<V>)
    | Where(child: Query, keep: V -> bool)
    | EdgesOf(child: Query, edges: V -> seq<V>, most: nat)
    | EndOf(child: Query, end: V -> V)
    | EndsOf(child: Query, ends: (V -> V, V -> V), forward: bool)
    | Distinct(child: Query)
    | First(child: Query)
    | Zip(left: Query, right: Query)

  ghost predicate WellFormed(q: Query) {
    match q
    case Rows(rows) => NoRepeats(rows)
    case Where(child, _) => WellFormed(child)
    case EdgesOf(child, edges, most) => WellFormed(child) && IsDistinct(child) && forall n :: NoRepeats(edges(n)) && |edges(n)| <= most
    case EndOf(child, _) => WellFormed(child)
    case EndsOf(child, _, _) => WellFormed(child) && IsWhole(child)
    case Distinct(child) => WellFormed(child)
    case First(child) => WellFormed(child)
    case Zip(left, right) => WellFormed(left) && WellFormed(right)
  }

  // Never gives a value twice in one read. Queries for nodes do not: QuerySources remembers the ids that it has seen.
  predicate IsDistinct(q: Query) {
    match q
    case Rows(_) => true
    case Where(child, _) => IsDistinct(child)
    case Distinct(_) => true
    case First(_) => true
    case _ => false
  }

  // Going on from a cursor gives all that comes later, even what has been returned already. So do queries for edges.
  predicate IsWhole(q: Query) {
    match q
    case Rows(_) => true
    case Where(child, _) => IsWhole(child)
    case EdgesOf(_, _, _) => true
    case EndOf(child, _) => IsWhole(child)
    case First(_) => true
    case _ => false
  }

  ghost predicate NoRepeats(s: seq<V>) {
    forall i, j :: 0 <= i < j < |s| ==> s[i] != s[j]
  }

  // ---- Reading ----

  function Read(q: Query, start: Start): seq<Item>
    decreases q, 0
  {
    match q
    case Rows(rows) => (
      match start
      case Beginning => RowItems(rows)
      case After(c) => if c.Row? && c.row in rows then RowItems(rows[IndexOf(rows, c.row) + 1..]) else []
      case At(c) => if c.Row? && c.row in rows then RowItems(rows[IndexOf(rows, c.row)..]) else [])
    case Where(child, keep) => (
      match start
      case Beginning => Kept(Read(child, Beginning), keep)
      case After(c) => if c.Mark? then Kept(Read(child, After(c.item)), keep) else []
      case At(c) => if c.Mark? then Kept(Read(child, At(c.item)), keep) else [])
    case EdgesOf(child, edges, _) => (
      match start
      case Beginning => EdgeItems(Read(child, Beginning), edges)
      case After(c) => if c.EdgeRow? then EdgesFrom(Read(child, At(c.node)), edges, c.edge, 1) else []
      case At(c) => if c.EdgeRow? then EdgesFrom(Read(child, At(c.node)), edges, c.edge, 0) else [])
    case EndOf(child, end) => OneEnd(Read(child, start), end)
    case EndsOf(child, ends, forward) => (
      match start
      case Beginning => BothEnds(Read(child, Beginning), ends, forward)
      case After(c) => if c.End? && c.index in {0, 1} then EndsFrom(child, ends, forward, c, false) else []
      case At(c) => if c.End? && c.index in {0, 1} then EndsFrom(child, ends, forward, c, true) else [])
    case Distinct(child) => FirstOfEach(Read(child, start), {})
    case First(child) => (
      // Asked to go on only by the edges of its node, so never after it, and only at the item that it gave
      var all := Read(child, Beginning);
      match start
      case Beginning => all[..if all == [] then 0 else 1]
      case After(_) => []
      case At(c) =>
        var at := Read(child, At(c));
        if all != [] && all[0].cursor == c && at != [] then at[..1] else [])
    case Zip(left, right) => (
      match start
      case Beginning => Merge(0, Read(left, Beginning), Read(right, Beginning), None, None)
      case After(c) =>
        if c.Taken? && c.side in {0, 1} then
          Merge(OtherSide(c.side), Read(left, Onward(c.first)), Read(right, Onward(c.second)), c.first, c.second)
        else []
      case At(c) =>
        if c.Taken? && c.side == 0 && c.first.Some? && Read(left, At(c.first.value)) != [] then
          Merge(0, Read(left, At(c.first.value)), Read(right, Onward(c.second)), c.first, c.second)
        else if c.Taken? && c.side == 1 && c.second.Some? && Read(right, At(c.second.value)) != [] then
          Merge(1, Read(left, Onward(c.first)), Read(right, At(c.second.value)), c.first, c.second)
        else [])
  }

  function Onward(last: Option<Cursor>): Start {
    if last.Some? then After(last.value) else Beginning
  }

  function IndexOf(s: seq<V>, v: V): nat
    requires v in s
    ensures IndexOf(s, v) < |s| && s[IndexOf(s, v)] == v
  {
    if s[0] == v then 0 else 1 + IndexOf(s[1..], v)
  }

  function RowItems(rows: seq<V>): seq<Item> {
    seq(|rows|, i requires 0 <= i < |rows| => Item(Row(rows[i]), rows[i]))
  }

  function Kept(s: seq<Item>, keep: V -> bool): seq<Item> {
    if s == [] then []
    else (if keep(s[0].value) then [Item(Mark(s[0].cursor), s[0].value)] else []) + Kept(s[1..], keep)
  }

  function EdgesOfNode(node: Cursor, edges: seq<V>): seq<Item> {
    seq(|edges|, i requires 0 <= i < |edges| => Item(EdgeRow(edges[i], node), edges[i]))
  }

  function EdgeItems(nodes: seq<Item>, edges: V -> seq<V>): seq<Item> {
    if nodes == [] then []
    else EdgesOfNode(nodes[0].cursor, edges(nodes[0].value)) + EdgeItems(nodes[1..], edges)
  }

  // The first node is that of the cursor's edge. Skip is 1 if the edge itself has been returned.
  function EdgesFrom(nodes: seq<Item>, edges: V -> seq<V>, edge: V, skip: nat): seq<Item>
    requires skip <= 1
  {
    if nodes == [] || edge !in edges(nodes[0].value) then []
    else
      var all := edges(nodes[0].value);
      EdgesOfNode(nodes[0].cursor, all[IndexOf(all, edge) + skip..]) + EdgeItems(nodes[1..], edges)
  }

  function OneEnd(s: seq<Item>, end: V -> V): seq<Item> {
    seq(|s|, i requires 0 <= i < |s| => Item(s[i].cursor, end(s[i].value)))
  }

  function EndItem(edge: Item, ends: (V -> V, V -> V), index: int): Item {
    Item(End(index, edge.cursor), if index == 0 then ends.0(edge.value) else ends.1(edge.value))
  }

  function EndsOfEdge(edge: Item, ends: (V -> V, V -> V), forward: bool): seq<Item> {
    if forward then [EndItem(edge, ends, 0), EndItem(edge, ends, 1)] else [EndItem(edge, ends, 1), EndItem(edge, ends, 0)]
  }

  function BothEnds(s: seq<Item>, ends: (V -> V, V -> V), forward: bool): seq<Item> {
    if s == [] then [] else EndsOfEdge(s[0], ends, forward) + BothEnds(s[1..], ends, forward)
  }

  // As ReadNodesOfEdgesAsync: the cursor's own edge is read again if it has an end that is still to come,
  // and its ends that have been returned are left out
  function EndsFrom(child: Query, ends: (V -> V, V -> V), forward: bool, c: Cursor, isAt: bool): seq<Item>
    requires c.End?
    decreases child, 1
  {
    if IsEdgeReadAgain(c.index, 2, forward, isAt) then
      var s := Read(child, At(c.edgeCursor));
      if s == [] then [] else NotPassed(EndsOfEdge(s[0], ends, forward), c.index, forward, isAt) + BothEnds(s[1..], ends, forward)
    else BothEnds(Read(child, After(c.edgeCursor)), ends, forward)
  }

  function NotPassed(s: seq<Item>, cursorIndex: int, forward: bool, isAt: bool): seq<Item>
    requires forall item <- s :: item.cursor.End?
  {
    if s == [] then []
    else (if IsTargetPassed(s[0].cursor.index, cursorIndex, forward, isAt) then [] else [s[0]]) + NotPassed(s[1..], cursorIndex, forward, isAt)
  }

  function FirstOfEach(s: seq<Item>, seen: set<V>): seq<Item> {
    if s == [] then []
    else if s[0].value in seen then FirstOfEach(s[1..], seen)
    else [s[0]] + FirstOfEach(s[1..], seen + {s[0].value})
  }

  function SideOf(s: seq<Item>): ZipSide {
    if s == [] then IsEnded else HasItem
  }

  // lastA and lastB are the last items that were taken from each side
  function Merge(turn: int, a: seq<Item>, b: seq<Item>, lastA: Option<Cursor>, lastB: Option<Cursor>): seq<Item>
    decreases |a| + |b|
  {
    var step := NextZipStep(turn, SideOf(a), SideOf(b));
    if !step.TakeFrom? then []
    else if step.side == 0 && a != [] then
      [Item(Taken(0, Some(a[0].cursor), lastB), a[0].value)] + Merge(OtherSide(0), a[1..], b, Some(a[0].cursor), lastB)
    else if step.side != 0 && b != [] then
      [Item(Taken(1, lastA, Some(b[0].cursor)), b[0].value)] + Merge(OtherSide(1), a, b[1..], lastA, Some(b[0].cursor))
    else []
  }

  // ---- What it means ----

  // The items that belong, from the plain lists
  ghost predicate Belongs(q: Query, v: V) {
    match q
    case Rows(rows) => v in rows
    case Where(child, keep) => Belongs(child, v) && keep(v)
    case EdgesOf(child, edges, _) => exists n :: Belongs(child, n) && v in edges(n)
    case EndOf(child, end) => exists e :: Belongs(child, e) && v == end(e)
    case EndsOf(child, ends, _) => exists e :: Belongs(child, e) && (v == ends.0(e) || v == ends.1(e))
    case Distinct(child) => Belongs(child, v)
    case First(child) => Read(child, Beginning) != [] && v == Read(child, Beginning)[0].value
    case Zip(left, right) => Belongs(left, v) || Belongs(right, v)
  }

  function Values(s: seq<Item>): set<V> {
    set item <- s :: item.value
  }

  // How much is left after a cursor. Only that it goes down matters.
  function Rank(q: Query, c: Cursor): nat
    decreases q, 0
  {
    match q
    case Rows(rows) => if c.Row? && c.row in rows then |rows| - 1 - IndexOf(rows, c.row) else 0
    case Where(child, _) => if c.Mark? then Rank(child, c.item) else 0
    case EdgesOf(child, edges, most) =>
      if !c.EdgeRow? then 0
      else
        var nodes := Read(child, At(c.node));
        if nodes == [] || c.edge !in edges(nodes[0].value) then 0
        else
          var all := edges(nodes[0].value);
          Scaled(Rank(child, c.node), most) + |all| - 1 - IndexOf(all, c.edge)
    case EndOf(child, _) => Rank(child, c)
    case EndsOf(child, _, forward) => if c.End? then 2 * Rank(child, c.edgeCursor) + (if (c.index == 0) == forward then 1 else 0) else 0
    case Distinct(child) => Rank(child, c)
    case First(child) => Rank(child, c)
    case Zip(left, right) => if c.Taken? then RankOf(left, c.first) + RankOf(right, c.second) else 0
  }

  function RankOf(q: Query, c: Option<Cursor>): nat
    decreases q, 1
  {
    if c.Some? then Rank(q, c.value) else Top(q)
  }

  function Scaled(rank: nat, most: nat): nat { rank * (most + 1) }

  function Top(q: Query): nat {
    match q
    case Rows(rows) => |rows|
    case Where(child, _) => Top(child)
    case EdgesOf(child, _, most) => Scaled(Top(child), most)
    case EndOf(child, _) => Top(child)
    case EndsOf(child, _, _) => 2 * Top(child)
    case Distinct(child) => Top(child)
    case First(child) => Top(child)
    case Zip(left, right) => Top(left) + Top(right)
  }

  lemma ScaledGoesDown(a: nat, b: nat, most: nat, extra: nat)
    requires a < b && extra <= most
    ensures Scaled(a, most) + extra < Scaled(b, most)
  {
    assert (a + 1) * (most + 1) <= b * (most + 1) by { MultiplyKeepsOrder(a + 1, b, most + 1); }
  }

  lemma MultiplyKeepsOrder(a: nat, b: nat, c: nat)
    requires a <= b
    ensures a * c <= b * c
  {}

  // ---- The promises ----

  // The cursors that the query gives, so not those that somebody has made up
  ghost predicate Known(q: Query, c: Cursor)
    decreases q
  {
    match q
    case Rows(rows) => c.Row? && c.row in rows
    case Where(child, keep) => c.Mark? && Known(child, c.item) && Read(child, At(c.item)) != [] && keep(Read(child, At(c.item))[0].value)
    case EdgesOf(child, edges, _) =>
      c.EdgeRow? && Known(child, c.node) && Read(child, At(c.node)) != [] && c.edge in edges(Read(child, At(c.node))[0].value)
    case EndOf(child, _) => Known(child, c)
    case EndsOf(child, _, _) => c.End? && c.index in {0, 1} && Known(child, c.edgeCursor)
    case Distinct(child) => Known(child, c)
    case First(child) => Known(child, c) && Read(child, Beginning) != [] && Read(child, Beginning)[0].cursor == c
    case Zip(left, right) =>
      && c.Taken? && c.side in {0, 1} && (if c.side == 0 then c.first.Some? else c.second.Some?)
      && (c.first.Some? ==> Known(left, c.first.value)) && (c.second.Some? ==> Known(right, c.second.value))
  }

  ghost predicate KnownStart(q: Query, start: Start) {
    start.Beginning? || Known(q, start.cursor)
  }

  // Everything that comes later than i is in rest, or has been returned
  ghost predicate Covered(s: seq<Item>, i: nat, rest: seq<Item>, isWhole: bool)
    requires i < |s|
  {
    && Values(s[i + 1..]) <= Values(s[..i + 1]) + Values(rest)
    && (isWhole ==> Values(s[i + 1..]) <= Values(rest))
  }

  ghost predicate RanksBelow(q: Query, s: seq<Item>, rank: nat) {
    forall i :: 0 <= i < |s| ==> Rank(q, s[i].cursor) < rank
  }

  ghost predicate GoodItem(q: Query, s: seq<Item>, i: nat)
    requires i < |s|
  {
    var c := s[i].cursor;
    var at := Read(q, At(c));
    && Known(q, c)
    && at != [] && at[0] == s[i]
    && Covered(s, i, Read(q, After(c)), IsWhole(q))
    && Covered(s, i, at[1..], IsWhole(q))
    && RanksBelow(q, Read(q, After(c)), Rank(q, c))
    && RanksBelow(q, at[1..], Rank(q, c))
    && Rank(q, c) < Top(q)
  }

  ghost predicate Good(q: Query, start: Start) {
    var s := Read(q, start);
    && (start.At? ==> s != [] && s[0].cursor == start.cursor)
    && (forall i :: 0 <= i < |s| ==> GoodItem(q, s, i))
    && (forall i :: 0 <= i < |s| ==> Belongs(q, s[i].value))
    && (IsDistinct(q) ==> forall i, j :: 0 <= i < j < |s| ==> s[i].value != s[j].value)
  }

  lemma AlwaysGood(q: Query, start: Start)
    requires WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 3
  {
    match q
    case Rows(rows) => RowsAreGood(q, start);
    case Where(_, _) => WhereIsGood(q, start);
    case EdgesOf(_, _, _) => EdgesAreGood(q, start);
    case EndOf(_, _) => EndIsGood(q, start);
    case EndsOf(_, _, _) => EndsAreGood(q, start);
    case Distinct(_) => DistinctIsGood(q, start);
    case First(_) => FirstIsGood(q, start);
    case Zip(_, _) => ZipIsGood(q, start);
  }

  // ---- Rows ----

  lemma IndexOfRow(rows: seq<V>, i: nat)
    requires NoRepeats(rows) && i < |rows|
    ensures IndexOf(rows, rows[i]) == i
  {}

  lemma ReadingFromARow(q: Query, i: nat)
    requires q.Rows? && WellFormed(q) && i < |q.rows|
    ensures Read(q, At(Row(q.rows[i]))) == RowItems(q.rows[i..])
    ensures Read(q, After(Row(q.rows[i]))) == RowItems(q.rows[i + 1..])
    ensures RanksBelow(q, RowItems(q.rows[i + 1..]), Rank(q, Row(q.rows[i])))
  {
    IndexOfRow(q.rows, i);
    var rest := RowItems(q.rows[i + 1..]);
    forall k | 0 <= k < |rest| ensures Rank(q, rest[k].cursor) < Rank(q, Row(q.rows[i])) {
      assert rest[k].cursor == Row(q.rows[i + 1 + k]);
      IndexOfRow(q.rows, i + 1 + k);
    }
  }

  function RowsFrom(rows: seq<V>, start: Start): nat {
    if start.Beginning? then 0
    else if start.cursor.Row? && start.cursor.row in rows then IndexOf(rows, start.cursor.row) + (if start.After? then 1 else 0)
    else |rows|
  }

  lemma RowsAreGood(q: Query, start: Start)
    requires q.Rows? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    var rows := q.rows;
    var s := Read(q, start);
    var from := RowsFrom(rows, start);
    assert s == RowItems(rows[from..]);
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) {
      ReadingFromARow(q, from + i);
      assert s[i] == Item(Row(rows[from + i]), rows[from + i]);
      assert s[i + 1..] == RowItems(rows[from + i + 1..]);
      assert RowItems(rows[from + i..])[1..] == RowItems(rows[from + i + 1..]);
    }
  }

  // ---- Where, and filters ----

  lemma KeptItem(s: seq<Item>, keep: V -> bool, i: nat) returns (k: nat)
    requires i < |Kept(s, keep)|
    ensures k < |s| && keep(s[k].value) && Kept(s, keep)[i] == Item(Mark(s[k].cursor), s[k].value)
    ensures Kept(s[..k + 1], keep) == Kept(s, keep)[..i + 1]
    ensures Kept(s[k + 1..], keep) == Kept(s, keep)[i + 1..]
  {
    var n := if keep(s[0].value) then 1 else 0;
    if i < n {
      k := 0;
      assert s[..1] == [s[0]];
      assert s[..1][1..] == [];
    } else {
      var m := KeptItem(s[1..], keep, i - n);
      k := m + 1;
      assert s[..k + 1][1..] == s[1..][..m + 1];
      assert s[k + 1..] == s[1..][m + 1..];
    }
  }

  lemma KeptValues(s: seq<Item>, keep: V -> bool)
    ensures Values(Kept(s, keep)) == set v <- Values(s) | keep(v)
  {
    if s != [] {
      KeptValues(s[1..], keep);
      assert s == [s[0]] + s[1..];
      ValuesOfBoth([s[0]], s[1..]);
      var head := if keep(s[0].value) then [Item(Mark(s[0].cursor), s[0].value)] else [];
      ValuesOfBoth(head, Kept(s[1..], keep));
    }
  }

  lemma ValuesOfBoth(a: seq<Item>, b: seq<Item>)
    ensures Values(a + b) == Values(a) + Values(b)
  {
    assert forall item :: item in a + b <==> item in a || item in b;
  }

  lemma KeptRanks(q: Query, s: seq<Item>, rank: nat)
    requires q.Where? && RanksBelow(q.child, s, rank)
    ensures RanksBelow(q, Kept(s, q.keep), rank)
  {
    forall i | 0 <= i < |Kept(s, q.keep)| ensures Rank(q, Kept(s, q.keep)[i].cursor) < rank {
      var k := KeptItem(s, q.keep, i);
    }
  }

  lemma WhereItemIsGood(q: Query, all: seq<Item>, s: seq<Item>, i: nat, k: nat)
    requires q.Where? && WellFormed(q) && i < |s| && k < |all| && GoodItem(q.child, all, k) && Belongs(q.child, all[k].value)
    requires q.keep(all[k].value) && s[i] == Item(Mark(all[k].cursor), all[k].value)
    requires Kept(all[..k + 1], q.keep) == s[..i + 1] && Kept(all[k + 1..], q.keep) == s[i + 1..]
    ensures GoodItem(q, s, i) && Belongs(q, s[i].value)
  {
    var at := Read(q.child, At(all[k].cursor));
    var rest := Read(q.child, After(all[k].cursor));
    assert Read(q, After(s[i].cursor)) == Kept(rest, q.keep);
    assert Read(q, At(s[i].cursor)) == [s[i]] + Kept(at[1..], q.keep);
    assert Read(q, At(s[i].cursor))[1..] == Kept(at[1..], q.keep);
    KeptRanks(q, at[1..], Rank(q.child, all[k].cursor));
    KeptRanks(q, rest, Rank(q.child, all[k].cursor));
    KeptValues(at[1..], q.keep);
    KeptValues(rest, q.keep);
    KeptValues(all[..k + 1], q.keep);
    KeptValues(all[k + 1..], q.keep);
  }

  function WhereStart(start: Start): Start
    requires start.Beginning? || start.cursor.Mark?
  {
    match start
    case Beginning => start
    case After(c) => After(c.item)
    case At(c) => At(c.item)
  }

  lemma WhereIsGood(q: Query, start: Start)
    requires q.Where? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    var childStart := WhereStart(start);
    AlwaysGood(q.child, childStart);
    var all := Read(q.child, childStart);
    var s := Read(q, start);
    assert s == Kept(all, q.keep);
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) && Belongs(q, s[i].value) {
      var k := KeptItem(all, q.keep, i);
      WhereItemIsGood(q, all, s, i, k);
    }
    if IsDistinct(q) {
      forall i, j | 0 <= i < j < |s| ensures s[i].value != s[j].value {
        var k := KeptItem(all, q.keep, i);
        var m := KeptItem(all[k + 1..], q.keep, j - i - 1);
        assert s[i + 1..][j - i - 1] == s[j];
        assert all[k + 1..][m] == all[k + 1 + m];
      }
    }
  }

  // ---- Edges of nodes ----

  // Without the first edges of the first node
  function EdgesWithout(nodes: seq<Item>, edges: V -> seq<V>, skip: nat): seq<Item>
    requires nodes != [] && skip <= |edges(nodes[0].value)|
  {
    EdgesOfNode(nodes[0].cursor, edges(nodes[0].value)[skip..]) + EdgeItems(nodes[1..], edges)
  }

  lemma EdgeItem(nodes: seq<Item>, edges: V -> seq<V>, skip: nat, i: nat) returns (n: nat, e: nat)
    requires nodes != [] && skip <= |edges(nodes[0].value)| && i < |EdgesWithout(nodes, edges, skip)|
    ensures n < |nodes| && e < |edges(nodes[n].value)| && (n == 0 ==> e >= skip)
    ensures EdgesWithout(nodes, edges, skip)[i] == Item(EdgeRow(edges(nodes[n].value)[e], nodes[n].cursor), edges(nodes[n].value)[e])
    ensures EdgesWithout(nodes, edges, skip)[i + 1..] == EdgesWithout(nodes[n..], edges, e + 1)
    decreases |nodes|
  {
    var s := EdgesWithout(nodes, edges, skip);
    var all := edges(nodes[0].value);
    if i < |all| - skip {
      n, e := 0, skip + i;
      assert s[i + 1..] == EdgesOfNode(nodes[0].cursor, all[e + 1..]) + EdgeItems(nodes[1..], edges);
      assert nodes[0..] == nodes;
    } else {
      var later := nodes[1..];
      assert later != [];
      assert EdgeItems(later, edges) == EdgesWithout(later, edges, 0) by { assert edges(later[0].value)[0..] == edges(later[0].value); }
      var m;
      m, e := EdgeItem(later, edges, 0, i - (|all| - skip));
      n := m + 1;
      assert nodes[n..] == later[m..];
    }
  }

  lemma EdgeValues(nodes: seq<Item>, edges: V -> seq<V>)
    ensures forall v :: v in Values(EdgeItems(nodes, edges)) <==> exists n :: n in Values(nodes) && v in edges(n)
  {
    if nodes != [] {
      EdgeValues(nodes[1..], edges);
      ValuesOfBoth(EdgesOfNode(nodes[0].cursor, edges(nodes[0].value)), EdgeItems(nodes[1..], edges));
      ValuesOfBoth([nodes[0]], nodes[1..]);
      assert nodes == [nodes[0]] + nodes[1..];
      ValuesOfNode(nodes[0].cursor, edges(nodes[0].value));
      assert Values([nodes[0]]) == {nodes[0].value} by { assert nodes[0] in [nodes[0]]; }
    }
  }

  lemma ValuesOfNode(node: Cursor, edges: seq<V>)
    ensures forall v :: v in Values(EdgesOfNode(node, edges)) <==> v in edges
  {
    forall v | v in edges ensures v in Values(EdgesOfNode(node, edges)) {
      var i :| 0 <= i < |edges| && edges[i] == v;
      assert EdgesOfNode(node, edges)[i].value == v;
    }
  }

  // Edges of later nodes, or later edges of this one, have a lower rank
  lemma EdgeRanks(q: Query, at: seq<Item>, e: nat)
    requires q.EdgesOf? && WellFormed(q) && at != [] && at == Read(q.child, At(at[0].cursor))
    requires Good(q.child, At(at[0].cursor)) && RanksBelow(q.child, at[1..], Rank(q.child, at[0].cursor))
    requires e < |q.edges(at[0].value)|
    ensures RanksBelow(q, EdgesWithout(at, q.edges, e + 1), Rank(q, EdgeRow(q.edges(at[0].value)[e], at[0].cursor)))
  {
    var c := at[0].cursor;
    var all := q.edges(at[0].value);
    IndexOfRow(all, e);
    var s := EdgesWithout(at, q.edges, e + 1);
    forall i | 0 <= i < |s| ensures Rank(q, s[i].cursor) < Rank(q, EdgeRow(all[e], c)) {
      var n, m := EdgeItem(at, q.edges, e + 1, i);
      IndexOfRow(q.edges(at[n].value), m);
      if n == 0 {
        assert m > e;
      } else {
        assert at[1..][n - 1] == at[n];
        assert GoodItem(q.child, at, n);
        ScaledGoesDown(Rank(q.child, at[n].cursor), Rank(q.child, c), q.most, |q.edges(at[n].value)| - 1 - m);
      }
    }
  }

  lemma EdgesAreGood(q: Query, start: Start)
    requires q.EdgesOf? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    var childStart := if start.Beginning? then start else At(start.cursor.node);
    AlwaysGood(q.child, childStart);
    var nodes := Read(q.child, childStart);
    var s := Read(q, start);
    if s == [] { return; }
    var skip := if start.Beginning? then 0 else IndexOf(q.edges(nodes[0].value), start.cursor.edge) + if start.After? then 1 else 0;
    assert s == EdgesWithout(nodes, q.edges, skip) by {
      assert q.edges(nodes[0].value)[0..] == q.edges(nodes[0].value);
    }
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) && Belongs(q, s[i].value) {
      var n, e := EdgeItem(nodes, q.edges, skip, i);
      EdgeIsGood(q, childStart, s, i, n, e);
    }
  }

  lemma EdgeIsGood(q: Query, childStart: Start, s: seq<Item>, i: nat, n: nat, e: nat)
    requires q.EdgesOf? && WellFormed(q) && Good(q.child, childStart) && i < |s|
    requires var nodes := Read(q.child, childStart);
      && n < |nodes| && e < |q.edges(nodes[n].value)|
      && s[i] == Item(EdgeRow(q.edges(nodes[n].value)[e], nodes[n].cursor), q.edges(nodes[n].value)[e])
      && s[i + 1..] == EdgesWithout(nodes[n..], q.edges, e + 1)
    ensures GoodItem(q, s, i) && Belongs(q, s[i].value)
    decreases q, 1
  {
    var nodes := Read(q.child, childStart);
    var c := nodes[n].cursor;
    var all := q.edges(nodes[n].value);
    var at := Read(q.child, At(c));
    assert GoodItem(q.child, nodes, n);
    AlwaysGood(q.child, At(c));
    IndexOfRow(all, e);
    var rest := EdgesWithout(at, q.edges, e + 1);
    assert Read(q, After(s[i].cursor)) == rest;
    assert Read(q, At(s[i].cursor)) == EdgesWithout(at, q.edges, e);
    assert all[e..] == [all[e]] + all[e + 1..];
    assert EdgesWithout(at, q.edges, e)[1..] == rest;
    EdgeRanks(q, at, e);
    ScaledGoesDown(Rank(q.child, c), Top(q.child), q.most, |all| - 1 - e);

    // The later nodes are all still to come, as none is the same as an earlier one
    assert Values(nodes[n + 1..]) <= Values(at[1..]) by {
      forall v | v in Values(nodes[n + 1..]) ensures v in Values(at[1..]) {
        var j :| 0 <= j < |nodes[n + 1..]| && nodes[n + 1..][j].value == v;
        assert nodes[n + 1 + j].value == v;
        assert v !in Values(nodes[..n + 1]);
      }
    }
    assert nodes[n..][1..] == nodes[n + 1..];
    EdgeValues(nodes[n + 1..], q.edges);
    EdgeValues(at[1..], q.edges);
    ValuesOfBoth(EdgesOfNode(c, all[e + 1..]), EdgeItems(nodes[n + 1..], q.edges));
    ValuesOfBoth(EdgesOfNode(c, all[e + 1..]), EdgeItems(at[1..], q.edges));
  }

  // ---- One end of each edge ----

  lemma EndValues(s: seq<Item>, end: V -> V)
    ensures forall v :: v in Values(OneEnd(s, end)) <==> exists e :: e in Values(s) && v == end(e)
  {
    forall e | e in Values(s) ensures end(e) in Values(OneEnd(s, end)) {
      var i :| 0 <= i < |s| && s[i].value == e;
      assert OneEnd(s, end)[i].value == end(e);
    }
  }

  lemma EndIsGood(q: Query, start: Start)
    requires q.EndOf? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    AlwaysGood(q.child, start);
    var all := Read(q.child, start);
    var s := Read(q, start);
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) && Belongs(q, s[i].value) {
      assert GoodItem(q.child, all, i);
      var c := s[i].cursor;
      var at := Read(q.child, At(c));
      assert s[i + 1..] == OneEnd(all[i + 1..], q.end);
      assert s[..i + 1] == OneEnd(all[..i + 1], q.end);
      assert Read(q, At(c))[1..] == OneEnd(at[1..], q.end);
      EndValues(all[i + 1..], q.end);
      EndValues(all[..i + 1], q.end);
      EndValues(at[1..], q.end);
      EndValues(Read(q.child, After(c)), q.end);
      forall k | 0 <= k < |at[1..]| ensures Rank(q, OneEnd(at[1..], q.end)[k].cursor) < Rank(q, c) {
        assert Rank(q.child, at[1..][k].cursor) < Rank(q.child, c);
      }
    }
  }

  // ---- Each value once ----

  lemma FirstOfEachItem(s: seq<Item>, seen: set<V>, i: nat) returns (k: nat)
    requires i < |FirstOfEach(s, seen)|
    ensures k < |s| && FirstOfEach(s, seen)[i] == s[k]
    ensures Values(s[..k + 1]) <= seen + Values(FirstOfEach(s, seen)[..i + 1])
    ensures Values(FirstOfEach(s, seen)[i + 1..]) <= Values(s[k + 1..])
  {
    ValuesOfBoth([s[0]], s[1..]);
    if s[0].value in seen {
      var m := FirstOfEachItem(s[1..], seen, i);
      k := m + 1;
      assert s[..k + 1] == [s[0]] + s[1..][..m + 1];
      ValuesOfBoth([s[0]], s[1..][..m + 1]);
      assert s[k + 1..] == s[1..][m + 1..];
    } else {
      var later := FirstOfEach(s[1..], seen + {s[0].value});
      if i == 0 {
        k := 0;
        assert s[..1] == [s[0]] == FirstOfEach(s, seen)[..1];
        assert FirstOfEach(s, seen)[1..] == later;
        FirstOfEachValues(s[1..], seen + {s[0].value});
      } else {
        var m := FirstOfEachItem(s[1..], seen + {s[0].value}, i - 1);
        k := m + 1;
        assert s[..k + 1] == [s[0]] + s[1..][..m + 1];
        ValuesOfBoth([s[0]], s[1..][..m + 1]);
        assert s[k + 1..] == s[1..][m + 1..];
        assert FirstOfEach(s, seen)[..i + 1] == [s[0]] + later[..i];
        ValuesOfBoth([s[0]], later[..i]);
        assert FirstOfEach(s, seen)[i + 1..] == later[i..];
      }
    }
  }

  lemma FirstOfEachValues(s: seq<Item>, seen: set<V>)
    ensures Values(FirstOfEach(s, seen)) == Values(s) - seen
    ensures var d := FirstOfEach(s, seen); forall i, j :: 0 <= i < j < |d| ==> d[i].value != d[j].value
  {
    if s != [] {
      assert s == [s[0]] + s[1..];
      ValuesOfBoth([s[0]], s[1..]);
      assert Values([s[0]]) == {s[0].value} by { assert s[0] in [s[0]]; }
      if s[0].value in seen {
        FirstOfEachValues(s[1..], seen);
      } else {
        var later := FirstOfEach(s[1..], seen + {s[0].value});
        FirstOfEachValues(s[1..], seen + {s[0].value});
        ValuesOfBoth([s[0]], later);
        forall j | 0 <= j < |later| ensures later[j].value != s[0].value {
          assert later[j].value in Values(later);
        }
      }
    }
  }

  lemma FirstOfEachRanks(q: Query, s: seq<Item>, seen: set<V>, rank: nat)
    requires q.Distinct? && RanksBelow(q.child, s, rank)
    ensures RanksBelow(q, FirstOfEach(s, seen), rank)
  {
    forall i | 0 <= i < |FirstOfEach(s, seen)| ensures Rank(q, FirstOfEach(s, seen)[i].cursor) < rank {
      var k := FirstOfEachItem(s, seen, i);
    }
  }

  lemma DistinctIsGood(q: Query, start: Start)
    requires q.Distinct? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    AlwaysGood(q.child, start);
    var all := Read(q.child, start);
    var s := Read(q, start);
    FirstOfEachValues(all, {});
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) && Belongs(q, s[i].value) {
      var k := FirstOfEachItem(all, {}, i);
      assert GoodItem(q.child, all, k);
      var c := s[i].cursor;
      var at := Read(q.child, At(c));
      var rest := Read(q.child, After(c));
      assert {} + {at[0].value} == {at[0].value};
      assert Read(q, At(c)) == [at[0]] + FirstOfEach(at[1..], {at[0].value});
      assert Read(q, At(c))[1..] == FirstOfEach(at[1..], {at[0].value});
      FirstOfEachRanks(q, at[1..], {at[0].value}, Rank(q.child, c));
      FirstOfEachRanks(q, rest, {}, Rank(q.child, c));
      FirstOfEachValues(at[1..], {at[0].value});
      FirstOfEachValues(rest, {});
      assert s[i] in s[..i + 1] by { assert s[..i + 1][i] == s[i]; }
    }
  }

  // ---- The first ----

  lemma FirstIsGood(q: Query, start: Start)
    requires q.First? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    AlwaysGood(q.child, Beginning);
    var all := Read(q.child, Beginning);
    var s := Read(q, start);
    if all != [] { assert GoodItem(q.child, all, 0); }
    if s != [] {
      assert s == [all[0]];
      assert Read(q, At(s[0].cursor)) == [all[0]];
      assert s[1..] == [];
    }
  }

  // ---- Both ends of each edge ----

  // Without the first ends of the first edge
  function EndsWithout(s: seq<Item>, ends: (V -> V, V -> V), forward: bool, skip: nat): seq<Item>
    requires s != [] && skip <= 2
  {
    EndsOfEdge(s[0], ends, forward)[skip..] + BothEnds(s[1..], ends, forward)
  }

  lemma EndsItem(s: seq<Item>, ends: (V -> V, V -> V), forward: bool, skip: nat, i: nat) returns (n: nat, e: nat)
    requires s != [] && skip <= 2 && i < |EndsWithout(s, ends, forward, skip)|
    ensures n < |s| && e < 2 && (n == 0 ==> e >= skip)
    ensures EndsWithout(s, ends, forward, skip)[i] == EndsOfEdge(s[n], ends, forward)[e]
    ensures EndsWithout(s, ends, forward, skip)[i + 1..] == EndsWithout(s[n..], ends, forward, e + 1)
    decreases |s|
  {
    if i < 2 - skip {
      n, e := 0, skip + i;
      assert s[0..] == s;
    } else {
      var later := s[1..];
      assert later != [];
      assert BothEnds(later, ends, forward) == EndsWithout(later, ends, forward, 0);
      var m;
      m, e := EndsItem(later, ends, forward, 0, i - (2 - skip));
      n := m + 1;
      assert s[n..] == later[m..];
    }
  }

  lemma BothEndsValues(s: seq<Item>, ends: (V -> V, V -> V), forward: bool)
    ensures forall v :: v in Values(BothEnds(s, ends, forward)) <==> exists e :: e in Values(s) && (v == ends.0(e) || v == ends.1(e))
  {
    if s != [] {
      var two := EndsOfEdge(s[0], ends, forward);
      BothEndsValues(s[1..], ends, forward);
      ValuesOfBoth(two, BothEnds(s[1..], ends, forward));
      ValuesOfBoth([s[0]], s[1..]);
      assert s == [s[0]] + s[1..];
      assert Values([s[0]]) == {s[0].value} by { assert s[0] in [s[0]]; }
      assert Values(two) == {ends.0(s[0].value), ends.1(s[0].value)} by { assert two[0] in two && two[1] in two; }
    }
  }

  // The end that comes first or second
  function Position(index: int, forward: bool): nat {
    if (index == 0) == forward then 0 else 1
  }

  lemma EndsFromIs(child: Query, ends: (V -> V, V -> V), forward: bool, c: Cursor, isAt: bool)
    requires c.End? && c.index in {0, 1}
    ensures var skip := Position(c.index, forward) + if isAt then 0 else 1;
      var at := Read(child, At(c.edgeCursor));
      EndsFrom(child, ends, forward, c, isAt)
        == if skip == 2 then BothEnds(Read(child, After(c.edgeCursor)), ends, forward)
           else if at == [] then [] else EndsWithout(at, ends, forward, skip)
  {
    var skip := Position(c.index, forward) + if isAt then 0 else 1;
    var at := Read(child, At(c.edgeCursor));
    if skip < 2 && at != [] {
      var two := EndsOfEdge(at[0], ends, forward);
      assert two[1..][1..] == [];
      assert NotPassed(two[1..], c.index, forward, isAt) == two[1..];
      assert NotPassed(two, c.index, forward, isAt) == two[skip..];
    }
  }

  lemma EndsRanks(q: Query, s: seq<Item>, skip: nat, rank: nat)
    requires q.EndsOf? && s != [] && skip <= 2 && RanksBelow(q.child, s[1..], rank)
    requires forall e :: skip <= e < 2 ==> Rank(q, EndsOfEdge(s[0], q.ends, q.forward)[e].cursor) < 2 * rank + (if skip == 1 then 1 else 0)
    ensures RanksBelow(q, EndsWithout(s, q.ends, q.forward, skip), 2 * rank + (if skip == 1 then 1 else 0))
  {
    var all := EndsWithout(s, q.ends, q.forward, skip);
    forall i | 0 <= i < |all| ensures Rank(q, all[i].cursor) < 2 * rank + (if skip == 1 then 1 else 0) {
      var n, e := EndsItem(s, q.ends, q.forward, skip, i);
      if n > 0 { assert s[1..][n - 1] == s[n]; }
    }
  }

  lemma EndsAreGood(q: Query, start: Start)
    requires q.EndsOf? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    var s := Read(q, start);
    var skip := 0;
    var childStart := start;
    if !start.Beginning? {
      EndsFromIs(q.child, q.ends, q.forward, start.cursor, start.At?);
      var p := Position(start.cursor.index, q.forward) + if start.At? then 0 else 1;
      if p == 2 { childStart := After(start.cursor.edgeCursor); } else { childStart, skip := At(start.cursor.edgeCursor), p; }
    }
    AlwaysGood(q.child, childStart);
    var edges := Read(q.child, childStart);
    if edges == [] { return; }
    assert s == EndsWithout(edges, q.ends, q.forward, skip);
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) && Belongs(q, s[i].value) {
      var n, e := EndsItem(edges, q.ends, q.forward, skip, i);
      EndsItemIsGood(q, childStart, s, i, n, e);
    }
  }

  // What is read from the cursor of the edge at[0]
  lemma EndsReads(q: Query, c: Cursor, at: seq<Item>, e: nat)
    requires q.EndsOf? && e < 2 && c.End? && at != [] && at == Read(q.child, At(c.edgeCursor)) && at[0].cursor == c.edgeCursor
    requires c == EndsOfEdge(at[0], q.ends, q.forward)[e].cursor
    ensures var two := EndsOfEdge(at[0], q.ends, q.forward);
      && Read(q, At(c)) == [two[e]] + EndsWithout(at, q.ends, q.forward, e + 1)
      && Read(q, After(c)) == if e == 0 then EndsWithout(at, q.ends, q.forward, 1) else BothEnds(Read(q.child, After(c.edgeCursor)), q.ends, q.forward)
  {
    assert c.index in {0, 1} && Position(c.index, q.forward) == e;
    var two := EndsOfEdge(at[0], q.ends, q.forward);
    var later := BothEnds(at[1..], q.ends, q.forward);
    assert Read(q, At(c)) == [two[e]] + EndsWithout(at, q.ends, q.forward, e + 1) by {
      EndsFromIs(q.child, q.ends, q.forward, c, true);
      assert Read(q, At(c)) == EndsWithout(at, q.ends, q.forward, e) == two[e..] + later;
      assert two[e..] == [two[e]] + two[e + 1..];
      assert ([two[e]] + two[e + 1..]) + later == [two[e]] + (two[e + 1..] + later);
    }
    EndsFromIs(q.child, q.ends, q.forward, c, false);
  }

  lemma BothEndsRanks(q: Query, s: seq<Item>, rank: nat)
    requires q.EndsOf? && RanksBelow(q.child, s, rank)
    ensures RanksBelow(q, BothEnds(s, q.ends, q.forward), 2 * rank)
  {
    if s != [] {
      assert BothEnds(s, q.ends, q.forward) == EndsWithout(s, q.ends, q.forward, 0);
      forall k | 0 <= k < |s[1..]| ensures Rank(q.child, s[1..][k].cursor) < rank { assert s[1..][k] == s[k + 1]; }
      EndsRanks(q, s, 0, rank);
    }
  }

  lemma EndsValues(q: Query, item: Item, e: nat, s: seq<Item>, rest: seq<Item>)
    requires q.EndsOf? && e < 2 && Values(s) <= Values(rest)
    ensures var two := EndsOfEdge(item, q.ends, q.forward);
      Values(two[e + 1..] + BothEnds(s, q.ends, q.forward)) <= Values(two[e + 1..] + BothEnds(rest, q.ends, q.forward))
  {
    var two := EndsOfEdge(item, q.ends, q.forward);
    BothEndsValues(s, q.ends, q.forward);
    BothEndsValues(rest, q.ends, q.forward);
    ValuesOfBoth(two[e + 1..], BothEnds(s, q.ends, q.forward));
    ValuesOfBoth(two[e + 1..], BothEnds(rest, q.ends, q.forward));
  }

  lemma EndsItemIsGood(q: Query, childStart: Start, s: seq<Item>, i: nat, n: nat, e: nat)
    requires q.EndsOf? && WellFormed(q) && Good(q.child, childStart) && i < |s| && e < 2
    requires var edges := Read(q.child, childStart);
      && n < |edges|
      && s[i] == EndsOfEdge(edges[n], q.ends, q.forward)[e]
      && s[i + 1..] == EndsWithout(edges[n..], q.ends, q.forward, e + 1)
    ensures GoodItem(q, s, i) && Belongs(q, s[i].value)
    decreases q, 1
  {
    var edges := Read(q.child, childStart);
    var c := s[i].cursor;
    var ec := edges[n].cursor;
    assert GoodItem(q.child, edges, n);
    assert Belongs(q.child, edges[n].value);
    var at := Read(q.child, At(ec));
    var after := Read(q.child, After(ec));
    var r := Rank(q.child, ec);
    EndsReads(q, c, at, e);
    var rest := EndsWithout(at, q.ends, q.forward, e + 1);
    assert Read(q, At(c))[1..] == rest;
    assert edges[n..][1..] == edges[n + 1..];
    EndsValues(q, edges[n], e, edges[n + 1..], at[1..]);
    assert Rank(q, c) == 2 * r + if e == 0 then 1 else 0;
    EndsRanks(q, at, e + 1, r);
    if e == 1 {
      EndsValues(q, edges[n], e, edges[n + 1..], after);
      assert EndsOfEdge(edges[n], q.ends, q.forward)[2..] == [];
      assert [] + BothEnds(after, q.ends, q.forward) == BothEnds(after, q.ends, q.forward);
      BothEndsRanks(q, after, r);
    }
  }

  // ---- Zip ----

  // x and y items have been taken from the sides when item i is given
  lemma MergeItem(turn: int, a: seq<Item>, b: seq<Item>, lastA: Option<Cursor>, lastB: Option<Cursor>, i: nat) returns (x: nat, y: nat)
    requires turn in {0, 1} && i < |Merge(turn, a, b, lastA, lastB)|
    ensures x <= |a| && y <= |b|
    ensures var s := Merge(turn, a, b, lastA, lastB);
      var c := s[i].cursor;
      && c.Taken? && c.side in {0, 1}
      && c.first == (if x == 0 then lastA else Some(a[x - 1].cursor))
      && c.second == (if y == 0 then lastB else Some(b[y - 1].cursor))
      && (c.side == 0 ==> x > 0 && s[i].value == a[x - 1].value)
      && (c.side == 1 ==> y > 0 && s[i].value == b[y - 1].value)
      && s[i + 1..] == Merge(OtherSide(c.side), a[x..], b[y..], c.first, c.second)
      && Values(s[..i + 1]) == Values(a[..x]) + Values(b[..y])
    ensures (turn == 0 && a != [] ==> x > 0) && (turn == 1 && b != [] ==> y > 0)
    decreases |a| + |b|
  {
    var s := Merge(turn, a, b, lastA, lastB);
    var c := s[0].cursor;
    var fromA := c.side == 0;
    var nextA := if fromA then a[1..] else a;
    var nextB := if fromA then b else b[1..];
    var later := Merge(OtherSide(c.side), nextA, nextB, c.first, c.second);
    assert s == [s[0]] + later;
    if i == 0 {
      x, y := if fromA then 1 else 0, if fromA then 0 else 1;
      assert s[..1] == [s[0]];
      if fromA { assert a[..1] == [a[0]]; } else { assert b[..1] == [b[0]]; }
      assert Values([s[0]]) == {s[0].value} by { assert s[0] in [s[0]]; }
      if fromA { assert Values([a[0]]) == {a[0].value} by { assert a[0] in [a[0]]; } }
      else { assert Values([b[0]]) == {b[0].value} by { assert b[0] in [b[0]]; } }
      assert a[0..] == a && b[0..] == b;
    } else {
      var x', y' := MergeItem(OtherSide(c.side), nextA, nextB, c.first, c.second, i - 1);
      x, y := if fromA then x' + 1 else x', if fromA then y' else y' + 1;
      assert s[..i + 1] == [s[0]] + later[..i];
      ValuesOfBoth([s[0]], later[..i]);
      assert Values([s[0]]) == {s[0].value} by { assert s[0] in [s[0]]; }
      if fromA {
        assert a[..x] == [a[0]] + nextA[..x'];
        ValuesOfBoth([a[0]], nextA[..x']);
        assert Values([a[0]]) == {a[0].value} by { assert a[0] in [a[0]]; }
        assert a[x..] == nextA[x'..];
      } else {
        assert b[..y] == [b[0]] + nextB[..y'];
        ValuesOfBoth([b[0]], nextB[..y']);
        assert Values([b[0]]) == {b[0].value} by { assert b[0] in [b[0]]; }
        assert b[y..] == nextB[y'..];
      }
    }
  }

  lemma MergeValues(turn: int, a: seq<Item>, b: seq<Item>, lastA: Option<Cursor>, lastB: Option<Cursor>)
    requires turn in {0, 1}
    ensures Values(Merge(turn, a, b, lastA, lastB)) == Values(a) + Values(b)
  {
    var s := Merge(turn, a, b, lastA, lastB);
    if s == [] {
      assert a == [] && b == [];
    } else {
      var x, y := MergeItem(turn, a, b, lastA, lastB, |s| - 1);
      assert s[..|s| - 1 + 1] == s;
      var side := s[|s| - 1].cursor.side;
      assert Merge(OtherSide(side), a[x..], b[y..], s[|s| - 1].cursor.first, s[|s| - 1].cursor.second) == [];
      assert a[..x] == a && b[..y] == b;
    }
  }

  lemma MergeRanks(q: Query, turn: int, a: seq<Item>, b: seq<Item>, lastA: Option<Cursor>, lastB: Option<Cursor>)
    requires q.Zip? && turn in {0, 1}
    requires RanksBelow(q.left, a, RankOf(q.left, lastA)) && RanksBelow(q.right, b, RankOf(q.right, lastB))
    ensures RanksBelow(q, Merge(turn, a, b, lastA, lastB), RankOf(q.left, lastA) + RankOf(q.right, lastB))
  {
    var s := Merge(turn, a, b, lastA, lastB);
    forall i | 0 <= i < |s| ensures Rank(q, s[i].cursor) < RankOf(q.left, lastA) + RankOf(q.right, lastB) {
      var x, y := MergeItem(turn, a, b, lastA, lastB, i);
    }
  }

  // What is left of one side, from the last item that was taken from it
  lemma OnwardIsGood(q: Query, last: Option<Cursor>)
    requires WellFormed(q) && (last.Some? ==> Known(q, last.value))
    ensures Good(q, Onward(last)) && RanksBelow(q, Read(q, Onward(last)), RankOf(q, last)) && RankOf(q, last) <= Top(q)
    decreases q, 4
  {
    AlwaysGood(q, Onward(last));
    if last.Some? {
      AlwaysGood(q, At(last.value));
      assert GoodItem(q, Read(q, At(last.value)), 0);
    } else {
      forall i | 0 <= i < |Read(q, Beginning)| ensures Rank(q, Read(q, Beginning)[i].cursor) < Top(q) {
        assert GoodItem(q, Read(q, Beginning), i);
      }
    }
  }

  lemma AllOf(s: seq<Item>, x: nat)
    requires x <= |s|
    ensures Values(s) == Values(s[..x]) + Values(s[x..])
  {
    assert s == s[..x] + s[x..];
    ValuesOfBoth(s[..x], s[x..]);
  }

  // One side: its list, of which x items have been taken
  ghost predicate SideIsGood(q: Query, s: seq<Item>, x: nat, last: Option<Cursor>)
    requires x <= |s|
  {
    && (last.Some? ==> Known(q, last.value))
    && Values(s[x..]) <= Values(s[..x]) + Values(Read(q, Onward(last)))
    && (x > 0 ==> last.Some? && GoodItem(q, s, x - 1) && last.value == s[x - 1].cursor)
  }

  lemma ZipIsGood(q: Query, start: Start)
    requires q.Zip? && WellFormed(q) && KnownStart(q, start)
    ensures Good(q, start)
    decreases q, 2
  {
    var (lastA, lastB) := if start.Beginning? then (None, None) else (start.cursor.first, start.cursor.second);
    var turn := if start.Beginning? then 0 else if start.At? then start.cursor.side else OtherSide(start.cursor.side);
    var startA := if start.At? && start.cursor.side == 0 then At(lastA.value) else Onward(lastA);
    var startB := if start.At? && start.cursor.side == 1 then At(lastB.value) else Onward(lastB);
    AlwaysGood(q.left, startA);
    AlwaysGood(q.right, startB);
    var a := Read(q.left, startA);
    var b := Read(q.right, startB);
    var s := Read(q, start);
    assert s == Merge(turn, a, b, lastA, lastB);
    forall i | 0 <= i < |s| ensures GoodItem(q, s, i) && Belongs(q, s[i].value) {
      var x, y := MergeItem(turn, a, b, lastA, lastB, i);
      var c := s[i].cursor;
      if x > 0 { assert GoodItem(q.left, a, x - 1); assert a[x - 1 + 1..] == a[x..]; }
      if y > 0 { assert GoodItem(q.right, b, y - 1); assert b[y - 1 + 1..] == b[y..]; }
      assert a[0..] == a && b[0..] == b;
      assert SideIsGood(q.left, a, x, c.first);
      assert SideIsGood(q.right, b, y, c.second);
      ZipItemIsGood(q, s, i, a, b, x, y);
    }
  }

  lemma ZipItemIsGood(q: Query, s: seq<Item>, i: nat, a: seq<Item>, b: seq<Item>, x: nat, y: nat)
    requires q.Zip? && WellFormed(q) && i < |s| && x <= |a| && y <= |b|
    requires var c := s[i].cursor;
      && c.Taken? && c.side in {0, 1}
      && SideIsGood(q.left, a, x, c.first) && SideIsGood(q.right, b, y, c.second)
      && (c.side == 0 ==> x > 0 && s[i].value == a[x - 1].value)
      && (c.side == 1 ==> y > 0 && s[i].value == b[y - 1].value)
      && s[i + 1..] == Merge(OtherSide(c.side), a[x..], b[y..], c.first, c.second)
      && Values(s[..i + 1]) == Values(a[..x]) + Values(b[..y])
    ensures GoodItem(q, s, i)
    decreases q, 1
  {
    var c := s[i].cursor;
    var other := OtherSide(c.side);
    var restA := Read(q.left, Onward(c.first));
    var restB := Read(q.right, Onward(c.second));
    OnwardIsGood(q.left, c.first);
    OnwardIsGood(q.right, c.second);
    MergeValues(other, a[x..], b[y..], c.first, c.second);
    MergeValues(other, restA, restB, c.first, c.second);
    MergeRanks(q, other, restA, restB, c.first, c.second);
    if c.side == 0 {
      var at := Read(q.left, At(c.first.value));
      assert at[0] == a[x - 1];
      assert Read(q, At(c)) == [s[i]] + Merge(1, at[1..], restB, c.first, c.second);
      assert Read(q, At(c))[1..] == Merge(1, at[1..], restB, c.first, c.second);
      MergeValues(1, at[1..], restB, c.first, c.second);
      MergeRanks(q, 1, at[1..], restB, c.first, c.second);
      assert Covered(a, x - 1, at[1..], IsWhole(q.left));
      assert a[x - 1 + 1..] == a[x..];
    } else {
      var at := Read(q.right, At(c.second.value));
      assert at[0] == b[y - 1];
      assert Read(q, At(c)) == [s[i]] + Merge(0, restA, at[1..], c.first, c.second);
      assert Read(q, At(c))[1..] == Merge(0, restA, at[1..], c.first, c.second);
      MergeValues(0, restA, at[1..], c.first, c.second);
      MergeRanks(q, 0, restA, at[1..], c.first, c.second);
      assert Covered(b, y - 1, at[1..], IsWhole(q.right));
      assert b[y - 1 + 1..] == b[y..];
    }
  }

  // ---- Everything that belongs is given ----

  ghost predicate HasFirst(q: Query) {
    match q
    case Rows(_) => false
    case First(_) => true
    case Zip(left, right) => HasFirst(left) || HasFirst(right)
    case _ => HasFirst(q.child)
  }

  // Reading from the beginning gives what belongs, and nothing else
  lemma ReadingGivesWhatBelongs(q: Query)
    requires WellFormed(q)
    ensures forall v :: v in Values(Read(q, Beginning)) <==> Belongs(q, v)
    decreases q
  {
    match q
    case Rows(rows) =>
      forall v | v in rows ensures v in Values(RowItems(rows)) {
        assert RowItems(rows)[IndexOf(rows, v)].value == v;
      }
    case Where(child, keep) =>
      ReadingGivesWhatBelongs(child);
      KeptValues(Read(child, Beginning), keep);
    case EdgesOf(child, edges, _) =>
      ReadingGivesWhatBelongs(child);
      EdgeValues(Read(child, Beginning), edges);
    case EndOf(child, end) =>
      ReadingGivesWhatBelongs(child);
      EndValues(Read(child, Beginning), end);
    case EndsOf(child, ends, forward) =>
      ReadingGivesWhatBelongs(child);
      BothEndsValues(Read(child, Beginning), ends, forward);
    case Distinct(child) =>
      ReadingGivesWhatBelongs(child);
      FirstOfEachValues(Read(child, Beginning), {});
    case First(child) =>
      var all := Read(child, Beginning);
      if all != [] {
        assert all[..1] == [all[0]];
        assert all[0] in all[..1];
      }
    case Zip(left, right) =>
      ReadingGivesWhatBelongs(left);
      ReadingGivesWhatBelongs(right);
      MergeValues(0, Read(left, Beginning), Read(right, Beginning), None, None);
  }

  // ---- Pages ----

  // Each page is read by going on after the last item of the one before
  ghost function Pages(q: Query, start: Start, size: nat): seq<Item>
    requires WellFormed(q) && KnownStart(q, start) && !start.At? && size > 0
    decreases if start.Beginning? then 1 else 0, if start.Beginning? then 0 else Rank(q, start.cursor)
  {
    var all := Read(q, start);
    if |all| <= size then all
    else
      AlwaysGood(q, start);
      assert GoodItem(q, all, size - 1);
      RankAfter(q, start);
      all[..size] + Pages(q, After(all[size - 1].cursor), size)
  }

  lemma RankAfter(q: Query, start: Start)
    requires WellFormed(q) && KnownStart(q, start)
    ensures start.After? ==> RanksBelow(q, Read(q, start), Rank(q, start.cursor))
  {
    if start.After? { OnwardIsGood(q, Some(start.cursor)); }
  }

  // The pages end, as Pages does. Together they have everything that reading it all at once has.
  lemma PagesMissNothing(q: Query, start: Start, size: nat)
    requires WellFormed(q) && KnownStart(q, start) && !start.At? && size > 0
    ensures Values(Read(q, start)) <= Values(Pages(q, start, size))
    ensures forall v :: v in Values(Pages(q, start, size)) ==> Belongs(q, v)
    decreases if start.Beginning? then 1 else 0, if start.Beginning? then 0 else Rank(q, start.cursor)
  {
    AlwaysGood(q, start);
    var all := Read(q, start);
    if |all| > size {
      assert GoodItem(q, all, size - 1);
      RankAfter(q, start);
      var next := After(all[size - 1].cursor);
      PagesMissNothing(q, next, size);
      AllOf(all, size);
      ValuesOfBoth(all[..size], Pages(q, next, size));
      assert all[size - 1 + 1..] == all[size..];
    }
  }

  // Whatever the size of the pages, together they have exactly what belongs
  lemma PagesGiveWhatBelongs(q: Query, size: nat)
    requires WellFormed(q) && size > 0
    ensures forall v :: v in Values(Pages(q, Beginning, size)) <==> Belongs(q, v)
  {
    ReadingGivesWhatBelongs(q);
    PagesMissNothing(q, Beginning, size);
  }

  // If there is said to be another page then it has an item
  lemma NextPageHasAnItem(q: Query, start: Start, size: nat)
    requires WellFormed(q) && KnownStart(q, start) && size > 0 && |Read(q, start)| > size
    requires IsDistinct(q) || IsWhole(q)
    ensures Read(q, After(Read(q, start)[size - 1].cursor)) != []
  {
    AlwaysGood(q, start);
    var all := Read(q, start);
    assert GoodItem(q, all, size - 1);
    var v := all[size].value;
    assert v in Values(all[size - 1 + 1..]) by { assert all[size..][0] == all[size]; }
    if IsDistinct(q) {
      assert v !in Values(all[..size - 1 + 1]);
    }
  }

  // ---- The order ----

  // Nothing has to be remembered to leave out repeats
  predicate IsExact(q: Query) {
    match q
    case Rows(_) => true
    case Where(child, _) => IsExact(child)
    case EdgesOf(child, _, _) => IsExact(child)
    case EndOf(child, _) => IsExact(child)
    case EndsOf(child, _, _) => IsExact(child)
    case Zip(left, right) => IsExact(left) && IsExact(right)
    case _ => false
  }

  ghost predicate ExactItem(q: Query, s: seq<Item>, i: nat)
    requires i < |s|
  {
    && Known(q, s[i].cursor)
    && Read(q, After(s[i].cursor)) == s[i + 1..]
    && Read(q, At(s[i].cursor)) == [s[i]] + s[i + 1..]
  }

  // Going on from an item gives the same items, in the same order and with the same cursors, as not stopping
  lemma GoingOnIsExact(q: Query, start: Start, i: nat)
    requires WellFormed(q) && KnownStart(q, start) && IsExact(q) && i < |Read(q, start)|
    ensures ExactItem(q, Read(q, start), i)
    decreases q, 1
  {
    AlwaysGood(q, start);
    assert GoodItem(q, Read(q, start), i);
    match q
    case Rows(rows) =>
      var from := RowsFrom(rows, start);
      ReadingFromARow(q, from + i);
      assert Read(q, start) == RowItems(rows[from..]);
      assert Read(q, start)[i + 1..] == RowItems(rows[from + i + 1..]);
    case Where(_, _) => WhereIsExact(q, start, i);
    case EdgesOf(_, _, _) => EdgesAreExact(q, start, i);
    case EndOf(child, end) => EndIsExact(q, start, i);
    case EndsOf(_, _, _) => EndsAreExact(q, start, i);
    case Zip(_, _) => ZipIsExact(q, start, i);
  }

  lemma WhereIsExact(q: Query, start: Start, i: nat)
    requires q.Where? && WellFormed(q) && KnownStart(q, start) && IsExact(q) && i < |Read(q, start)|
    ensures Read(q, start)[i].cursor.Mark?
    ensures Read(q, After(Read(q, start)[i].cursor)) == Read(q, start)[i + 1..]
    ensures Read(q, At(Read(q, start)[i].cursor)) == [Read(q, start)[i]] + Read(q, start)[i + 1..]
    decreases q, 0
  {
    var childStart := WhereStart(start);
    var all := Read(q.child, childStart);
    assert Read(q, start) == Kept(all, q.keep);
    var k := KeptItem(all, q.keep, i);
    GoingOnIsExact(q.child, childStart, k);
    assert ([all[k]] + all[k + 1..])[1..] == all[k + 1..];
  }

  // What is read from the cursor of edge e of the node at[0]
  lemma EdgesReads(q: Query, at: seq<Item>, e: nat)
    requires q.EdgesOf? && WellFormed(q) && at != [] && at == Read(q.child, At(at[0].cursor)) && e < |q.edges(at[0].value)|
    ensures var edge := q.edges(at[0].value)[e];
      var c := EdgeRow(edge, at[0].cursor);
      && Read(q, At(c)) == [Item(c, edge)] + EdgesWithout(at, q.edges, e + 1)
      && Read(q, After(c)) == EdgesWithout(at, q.edges, e + 1)
  {
    var all := q.edges(at[0].value);
    IndexOfRow(all, e);
    assert all[e..] == [all[e]] + all[e + 1..];
    assert EdgesOfNode(at[0].cursor, all[e..]) == [Item(EdgeRow(all[e], at[0].cursor), all[e])] + EdgesOfNode(at[0].cursor, all[e + 1..]);
  }

  lemma EdgesAreExact(q: Query, start: Start, i: nat)
    requires q.EdgesOf? && WellFormed(q) && KnownStart(q, start) && IsExact(q) && i < |Read(q, start)|
    ensures Read(q, After(Read(q, start)[i].cursor)) == Read(q, start)[i + 1..]
    ensures Read(q, At(Read(q, start)[i].cursor)) == [Read(q, start)[i]] + Read(q, start)[i + 1..]
    decreases q, 0
  {
    var childStart := if start.Beginning? then start else At(start.cursor.node);
    var nodes := Read(q.child, childStart);
    var skip := if start.Beginning? then 0 else IndexOf(q.edges(nodes[0].value), start.cursor.edge) + if start.After? then 1 else 0;
    assert Read(q, start) == EdgesWithout(nodes, q.edges, skip) by { assert q.edges(nodes[0].value)[0..] == q.edges(nodes[0].value); }
    var n, e := EdgeItem(nodes, q.edges, skip, i);
    GoingOnIsExact(q.child, childStart, n);
    assert nodes[n..] == [nodes[n]] + nodes[n + 1..];
    EdgesReads(q, nodes[n..], e);
  }

  lemma EndIsExact(q: Query, start: Start, i: nat)
    requires q.EndOf? && WellFormed(q) && KnownStart(q, start) && IsExact(q) && i < |Read(q, start)|
    ensures Read(q, After(Read(q, start)[i].cursor)) == Read(q, start)[i + 1..]
    ensures Read(q, At(Read(q, start)[i].cursor)) == [Read(q, start)[i]] + Read(q, start)[i + 1..]
    decreases q, 0
  {
    GoingOnIsExact(q.child, start, i);
  }

  lemma EndsAreExact(q: Query, start: Start, i: nat)
    requires q.EndsOf? && WellFormed(q) && KnownStart(q, start) && IsExact(q) && i < |Read(q, start)|
    ensures Read(q, After(Read(q, start)[i].cursor)) == Read(q, start)[i + 1..]
    ensures Read(q, At(Read(q, start)[i].cursor)) == [Read(q, start)[i]] + Read(q, start)[i + 1..]
    decreases q, 0
  {
    var skip, childStart := 0, start;
    if !start.Beginning? {
      EndsFromIs(q.child, q.ends, q.forward, start.cursor, start.At?);
      var p := Position(start.cursor.index, q.forward) + if start.At? then 0 else 1;
      if p == 2 { childStart := After(start.cursor.edgeCursor); } else { childStart, skip := At(start.cursor.edgeCursor), p; }
    }
    var all := Read(q.child, childStart);
    assert Read(q, start) == EndsWithout(all, q.ends, q.forward, skip);
    var n, e := EndsItem(all, q.ends, q.forward, skip, i);
    GoingOnIsExact(q.child, childStart, n);
    assert all[n..] == [all[n]] + all[n + 1..];
    EndsReads(q, Read(q, start)[i].cursor, all[n..], e);
    if e == 1 {
      assert EndsOfEdge(all[n], q.ends, q.forward)[2..] == [];
      assert EndsWithout(all[n..], q.ends, q.forward, 2) == BothEnds(all[n + 1..], q.ends, q.forward);
    }
  }

  lemma ZipIsExact(q: Query, start: Start, i: nat)
    requires q.Zip? && WellFormed(q) && KnownStart(q, start) && IsExact(q) && i < |Read(q, start)|
    ensures Read(q, After(Read(q, start)[i].cursor)) == Read(q, start)[i + 1..]
    ensures Read(q, At(Read(q, start)[i].cursor)) == [Read(q, start)[i]] + Read(q, start)[i + 1..]
    decreases q, 0
  {
    var (lastA, lastB) := if start.Beginning? then (None, None) else (start.cursor.first, start.cursor.second);
    var turn := if start.Beginning? then 0 else if start.At? then start.cursor.side else OtherSide(start.cursor.side);
    var startA := if start.At? && start.cursor.side == 0 then At(lastA.value) else Onward(lastA);
    var startB := if start.At? && start.cursor.side == 1 then At(lastB.value) else Onward(lastB);
    AlwaysGood(q.left, startA);
    AlwaysGood(q.right, startB);
    var a := Read(q.left, startA);
    var b := Read(q.right, startB);
    assert Read(q, start) == Merge(turn, a, b, lastA, lastB);
    var x, y := MergeItem(turn, a, b, lastA, lastB, i);
    SideIsExact(q.left, startA, lastA, x);
    SideIsExact(q.right, startB, lastB, y);
    var c := Read(q, start)[i].cursor;
    MergeStarts(c.side, a[x..], b[y..], c.first, c.second, Read(q, start)[i]);
  }

  // When x items of a side have been taken, going on after the last of them gives the others
  lemma SideIsExact(q: Query, start: Start, last: Option<Cursor>, x: nat)
    requires WellFormed(q) && KnownStart(q, start) && IsExact(q) && x <= |Read(q, start)|
    requires x == 0 ==> start == Onward(last)
    ensures var s := Read(q, start);
      var now := if x == 0 then last else Some(s[x - 1].cursor);
      && Read(q, Onward(now)) == s[x..]
      && (x > 0 ==> Read(q, At(s[x - 1].cursor)) == [s[x - 1]] + s[x..])
    decreases q, 2
  {
    if x > 0 { GoingOnIsExact(q, start, x - 1); }
  }

  lemma MergeStarts(side: int, a: seq<Item>, b: seq<Item>, first: Option<Cursor>, second: Option<Cursor>, item: Item)
    requires side in {0, 1} && item.cursor == Taken(side, first, second)
    requires if side == 0 then first.Some? else second.Some?
    ensures side == 0 ==> Merge(0, [Item(first.value, item.value)] + a, b, first, second) == [item] + Merge(1, a, b, first, second)
    ensures side == 1 ==> Merge(1, a, [Item(second.value, item.value)] + b, first, second) == [item] + Merge(0, a, b, first, second)
  {
    if side == 0 {
      assert ([Item(first.value, item.value)] + a)[1..] == a;
    } else {
      assert ([Item(second.value, item.value)] + b)[1..] == b;
    }
  }

  lemma PagesAreExact(q: Query, start: Start, size: nat)
    requires WellFormed(q) && KnownStart(q, start) && !start.At? && size > 0 && IsExact(q)
    ensures Pages(q, start, size) == Read(q, start)
    decreases if start.Beginning? then 1 else 0, if start.Beginning? then 0 else Rank(q, start.cursor)
  {
    var all := Read(q, start);
    if |all| > size {
      GoingOnIsExact(q, start, size - 1);
      RankAfter(q, start);
      PagesAreExact(q, After(all[size - 1].cursor), size);
      assert all == all[..size] + all[size..];
      assert all[size - 1 + 1..] == all[size..];
    }
  }

  // ---- Reading a batch at a time ----

  // The items arrive in batches of any size, some of them empty. A batch may say that there is certain to be more.
  datatype Batch = Batch(items: seq<Item>, isMoreKnown: bool)

  function ItemsOf(batches: seq<Batch>): seq<Item> {
    if batches == [] then [] else batches[0].items + ItemsOf(batches[1..])
  }

  predicate AreTrue(batches: seq<Batch>) {
    batches != [] ==> (batches[0].isMoreKnown ==> ItemsOf(batches[1..]) != []) && AreTrue(batches[1..])
  }

  // GraphQueryExecutionService.ReadPageAsync
  method ReadPage(batches: seq<Batch>, size: nat) returns (page: seq<Item>, hasMore: bool)
    requires AreTrue(batches) && size > 0
    ensures var all := ItemsOf(batches); page == (if |all| <= size then all else all[..size]) && hasMore == (|all| > size)
  {
    var items: seq<Item> := [];
    var left := batches;
    var step := NextPageStep(0, size, false, false);
    while step.ReadOn?
      invariant AreTrue(left) && items + ItemsOf(left) == ItemsOf(batches)
      invariant step.PageDone? ==> (|ItemsOf(batches)| > size) == step.hasMore && |items| >= if step.hasMore then size else |ItemsOf(batches)|
      decreases |left| + if step.ReadOn? then 1 else 0
    {
      if left == [] {
        step := NextPageStep(|items|, size, false, true);
      } else {
        items := items + left[0].items;
        var isMoreKnown := left[0].isMoreKnown;
        left := left[1..];
        step := NextPageStep(|items|, size, isMoreKnown, false);
      }
    }
    page := if |items| <= size then items else items[..size];
    hasMore := step.hasMore;
  }

  // QuerySources.SingleAsync
  method ReadSingle(batches: seq<Batch>) returns (step: SingleStep, items: seq<Item>)
    ensures step == if |ItemsOf(batches)| == 0 then FoundNone else if |ItemsOf(batches)| == 1 then FoundOne else FoundTooMany
    ensures step.FoundOne? ==> items == ItemsOf(batches)
  {
    items := [];
    var left := batches;
    step := NextSingleStep(0, false);
    while step.ReadSingleOn?
      invariant items + ItemsOf(left) == ItemsOf(batches)
      invariant step == NextSingleStep(|items|, false) || (left == [] && step == NextSingleStep(|items|, true))
      decreases |left| + if step.ReadSingleOn? then 1 else 0
    {
      if left == [] {
        step := NextSingleStep(|items|, true);
      } else {
        items := items + left[0].items;
        left := left[1..];
        step := NextSingleStep(|items|, false);
      }
    }
  }

  // Rows arrive in pages that say whether there are more. The filter can leave out all of those, and then nobody knows.
  lemma FilteredBatchesAreTrue(hasMoreRows: bool, later: seq<Item>, keep: V -> bool, isFiltered: bool)
    requires hasMoreRows ==> later != []
    ensures IsMoreKnown(hasMoreRows, isFiltered) ==> (if isFiltered then Kept(later, keep) else later) != []
  {}

  // The store only leaves out what the filter would, so filtering what it gives is the same as filtering everything
  lemma FilteringInTheStoreChangesNothing(s: seq<Item>, inStore: V -> bool, keep: V -> bool)
    requires forall v :: keep(v) ==> inStore(v)
    ensures Filter(Filter(s, inStore), keep) == Filter(s, keep)
  {
    if s != [] {
      FilteringInTheStoreChangesNothing(s[1..], inStore, keep);
      var later := Filter(s[1..], inStore);
      if inStore(s[0].value) {
        assert Filter(s, inStore) == [s[0]] + later;
        assert ([s[0]] + later)[1..] == later;
      } else {
        assert !keep(s[0].value);
        assert Filter(s, inStore) == later;
      }
    }
  }

  function Filter(s: seq<Item>, keep: V -> bool): seq<Item> {
    if s == [] then [] else (if keep(s[0].value) then [s[0]] else []) + Filter(s[1..], keep)
  }

  // A side of a zip whose next batch has not been read yet is never passed over, so when it is read does not matter
  lemma ZipWaitsForUnreadSides(turn: int, first: ZipSide, second: ZipSide, a: seq<Item>, b: seq<Item>)
    requires turn in {0, 1}
    requires !first.IsUnread? ==> first == SideOf(a)
    requires !second.IsUnread? ==> second == SideOf(b)
    ensures var step := NextZipStep(turn, first, second); step.FillSides? || step == NextZipStep(turn, SideOf(a), SideOf(b))
    ensures NextZipStep(turn, first, second).FillSides? ==> first.IsUnread? || second.IsUnread?
  {}
}
