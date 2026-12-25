include "GraphDecision.dfy"

// Proves that any number of concurrent puts leave a graph consistent: every property row
// agrees with its node or edge, no edge is left without its nodes, and a put based on an
// old version of a node is refused.
//
// A put reads what it needs, at different times, and then writes everything in one
// transaction (Transactions.dfy proves that is one step). So a history is a sequence
// of states, each a put on from the one before, and a put can have read from any of them.
module Graph {
  import opened LockDecision
  import opened StoreDecision
  import opened GraphDecision

  type Id(==) = int
  datatype EdgeId = EdgeId(kind: int, inId: Id, outId: Id)

  // A node or an edge. RDFTripleFactory makes a row for each property from it.
  type Rows = map<int, int>
  datatype Entity = Entity(rows: Rows, other: int)

  datatype StoredNode = StoredNode(version: Version, entity: Entity)

  // The stamp is new each time that the edge is written
  datatype StoredEdge = StoredEdge(stamp: int, entity: Entity)

  datatype Owner = OfNode(id: Id) | OfEdgeIn(edge: EdgeId) | OfEdgeOut(edge: EdgeId)

  datatype State = State(
    nodes: map<Id, StoredNode>,
    edges: map<EdgeId, StoredEdge>,
    rows: map<Owner, Rows>,
    // The first version of every node is kept, so an id is never used again
    usedIds: set<Id>,
    usedStamps: set<int>)

  function RowsOf(s: State, owner: Owner): Rows { if owner in s.rows then s.rows[owner] else map[] }

  predicate Touches(e: EdgeId, id: Id) { e.inId == id || e.outId == id }

  ghost predicate RowsAgree(s: State) {
    && (forall id :: RowsOf(s, OfNode(id)) == if id in s.nodes then s.nodes[id].entity.rows else map[])
    && (forall e :: RowsOf(s, OfEdgeIn(e)) == if e in s.edges then s.edges[e].entity.rows else map[])
    && (forall e :: RowsOf(s, OfEdgeOut(e)) == if e in s.edges then s.edges[e].entity.rows else map[])
  }

  ghost predicate EdgesHaveNodes(s: State) {
    forall e <- s.edges :: e.inId in s.nodes && e.outId in s.nodes
  }

  ghost predicate Consistent(s: State) {
    && RowsAgree(s)
    && (forall id <- s.nodes :: id in s.usedIds)
    && (forall e <- s.edges :: s.edges[e].stamp in s.usedStamps)
  }

  // --- A put ---

  datatype NodeChange = NodeChange(put: NodePut, version: Version, entity: Entity, isChecked: bool, isUnprotected: bool)

  datatype EdgeChange = CreateEdge(entity: Entity) | UpdateEdge(entity: Entity) | RemoveEdge

  // Every node that is put, checked, or at an end of an edge that is put
  datatype Put = Put(nodes: map<Id, NodeChange>, edges: map<EdgeId, EdgeChange>, stamp: int)

  // What was read, and in which state of the history
  datatype Reads = Reads(
    // For deleting a node: its version, and later whether it has edges
    versionAt: map<Id, nat>, edgesAt: map<Id, nat>,
    // For updating or deleting: the property rows. For an edge, its stamp is read first.
    nodeRowsAt: map<Id, nat>, stampAt: map<EdgeId, nat>, edgeRowsAt: map<EdgeId, nat>)

  function EdgePutsAt(put: Put, id: Id): EdgePuts {
    if exists e <- put.edges :: Touches(e, id) && !put.edges[e].RemoveEdge? then SomeAdded
    else if exists e <- put.edges :: Touches(e, id) then OnlyRemoves
    else NoEdgePuts
  }

  predicate HasOtherEdges(s: State, put: Put, id: Id) {
    exists e <- s.edges :: Touches(e, id) && e !in put.edges
  }

  // Whether the caller asked for its edges to be protected, a node that is updated or
  // deleted must be one that the caller had read
  ghost predicate CallerHadRead(s: State, id: Id, c: NodeChange) {
    id in s.usedIds && (id in s.nodes ==> s.nodes[id].version.node >= c.version.node - 1)
  }

  ghost predicate CanRead(history: seq<State>, put: Put, from: Reads) {
    && (forall id <- put.nodes | put.nodes[id].put.UpdateNode? || put.nodes[id].put.DeleteNode? ::
          && id in from.nodeRowsAt && from.nodeRowsAt[id] < |history|
          && CallerHadRead(history[from.nodeRowsAt[id]], id, put.nodes[id]))
    && (forall id <- put.nodes | put.nodes[id].put.DeleteNode? ::
          id in from.versionAt && id in from.edgesAt && from.versionAt[id] <= from.edgesAt[id] < |history|)
    && (forall e <- put.edges | !put.edges[e].CreateEdge? ::
          e in from.stampAt && e in from.edgeRowsAt && from.stampAt[e] <= from.edgeRowsAt[e] < |history|)
  }

  function StoredVersion(s: State, id: Id): Option<Version> { if id in s.nodes then Some(s.nodes[id].version) else None }

  function WriteFor(history: seq<State>, put: Put, from: Reads, id: Id): NodeWrite
    requires id in put.nodes
  {
    var c := put.nodes[id];
    var read := if c.put.DeleteNode? && id in from.versionAt && id in from.edgesAt
                   && from.versionAt[id] < |history| && from.edgesAt[id] < |history|
      then NodeRead(StoredVersion(history[from.versionAt[id]], id), HasOtherEdges(history[from.edgesAt[id]], put, id))
      else NodeRead(None, true);
    DecideNode(c.put, c.version, EdgePutsAt(put, id), c.isChecked, c.isUnprotected, read)
  }

  // --- The transaction, on the state when it commits ---

  predicate NodeHolds(s: State, id: Id, w: NodeWrite) {
    match w
    case NothingToWrite => true
    case Refused => false
    case OutOfDate => false
    case AddNode => id !in s.usedIds
    case ReplaceNode(c) => id in s.nodes && Holds(c, Some(s.nodes[id].version))
    case RemoveNode(c) => id in s.nodes && Holds(c, Some(s.nodes[id].version))
    case SetEdgesVersion(c, _) => id in s.nodes && Holds(c, Some(s.nodes[id].version))
    case CountEdge => id in s.nodes
    case CheckNode(c) => id in s.nodes && Holds(c, Some(s.nodes[id].version))
  }

  function NodeAfter(stored: StoredNode, w: NodeWrite, c: NodeChange): StoredNode {
    match w
    case ReplaceNode(_) => StoredNode(c.version, c.entity)
    case SetEdgesVersion(_, edges) => stored.(version := Version(stored.version.node, edges))
    case CountEdge => stored.(version := Version(stored.version.node, stored.version.edges + 1))
    case _ => stored
  }

  predicate RowsHold(stored: Rows, read: Rows, wanted: Rows) {
    forall k <- read.Keys + wanted.Keys ::
      match Change(read, wanted, k)
      case KeepRow => true
      case AddRow => k !in stored
      case ReplaceRow => k in stored
      case RemoveRow => k in stored
  }

  function Change(read: Rows, wanted: Rows, k: int): RowChange {
    ChangeRow(k in read, k in wanted, k in read && k in wanted && read[k] == wanted[k])
  }

  function RowsAfter(stored: Rows, read: Rows, wanted: Rows): Rows {
    map k <- stored.Keys + wanted.Keys | !Change(read, wanted, k).RemoveRow? && (k in stored || !Change(read, wanted, k).KeepRow?)
      :: if Change(read, wanted, k).KeepRow? then stored[k] else wanted[k]
  }

  lemma RowsAreAsWanted(stored: Rows, wanted: Rows)
    ensures RowsHold(stored, stored, wanted) && RowsAfter(stored, stored, wanted) == wanted
  {}

  // The rows that an owner had when read, and should have
  function ReadRows(history: seq<State>, put: Put, from: Reads, owner: Owner): Rows {
    match owner
    case OfNode(id) =>
      if id in put.nodes && (put.nodes[id].put.UpdateNode? || put.nodes[id].put.DeleteNode?) && id in from.nodeRowsAt && from.nodeRowsAt[id] < |history|
      then RowsOf(history[from.nodeRowsAt[id]], owner) else map[]
    case _ =>
      if owner.edge in put.edges && !put.edges[owner.edge].CreateEdge? && owner.edge in from.edgeRowsAt && from.edgeRowsAt[owner.edge] < |history|
      then RowsOf(history[from.edgeRowsAt[owner.edge]], owner) else map[]
  }

  function WantedRows(put: Put, owner: Owner): Rows {
    match owner
    case OfNode(id) =>
      if id in put.nodes && (put.nodes[id].put.UpdateNode? || put.nodes[id].put.CreateNode?) then put.nodes[id].entity.rows else map[]
    case _ =>
      if owner.edge in put.edges && !put.edges[owner.edge].RemoveEdge? then put.edges[owner.edge].entity.rows else map[]
  }

  ghost predicate EdgeHolds(history: seq<State>, s: State, put: Put, from: Reads, e: EdgeId)
    requires e in put.edges
  {
    if put.edges[e].CreateEdge? then e !in s.edges
    else
      && e in s.edges
      && e in from.stampAt && from.stampAt[e] < |history|
      && var before := history[from.stampAt[e]];
        // Without the edge there would be nothing to update or delete
        e in before.edges && before.edges[e].stamp == s.edges[e].stamp
  }

  // The put commits, taking the last state of the history to the next
  ghost predicate Commits(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0
  {
    && CanRead(history, put, from)
    && (forall e <- put.edges :: e.inId in put.nodes && e.outId in put.nodes)
    && NodesCommit(history, put, from, t)
    && EdgesCommit(history, put, from, t)
    && RowsCommit(history, put, from, t)
  }

  function Last(history: seq<State>): State requires |history| > 0 { history[|history| - 1] }

  ghost opaque predicate NodesCommit(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0
  {
    var s := Last(history);
    && (forall id <- put.nodes :: NodeHolds(s, id, WriteFor(history, put, from, id)))
    && (forall id :: id in t.nodes <==>
          if id in put.nodes && put.nodes[id].put.CreateNode? then true
          else id in s.nodes && !(id in put.nodes && put.nodes[id].put.DeleteNode?))
    && (forall id <- t.nodes :: t.nodes[id] ==
          if id !in put.nodes then s.nodes[id]
          else if put.nodes[id].put.CreateNode? then StoredNode(put.nodes[id].version, put.nodes[id].entity)
          else NodeAfter(s.nodes[id], WriteFor(history, put, from, id), put.nodes[id]))
    && t.usedIds == s.usedIds + set id <- put.nodes | put.nodes[id].put.CreateNode?
  }

  ghost opaque predicate EdgesCommit(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0
  {
    var s := Last(history);
    && put.stamp !in s.usedStamps
    && (forall e <- put.edges :: EdgeHolds(history, s, put, from, e))
    && (forall e :: e in t.edges <==> if e in put.edges then !put.edges[e].RemoveEdge? else e in s.edges)
    && (forall e <- t.edges :: t.edges[e] == if e in put.edges then StoredEdge(put.stamp, put.edges[e].entity) else s.edges[e])
    && t.usedStamps == s.usedStamps + {put.stamp}
  }

  ghost opaque predicate RowsCommit(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0
  {
    var s := Last(history);
    && (forall owner :: RowsHold(RowsOf(s, owner), ReadRows(history, put, from, owner), WantedRows(put, owner)))
    && (forall owner :: RowsOf(t, owner) == RowsAfter(RowsOf(s, owner), ReadRows(history, put, from, owner), WantedRows(put, owner)))
  }

  // --- What can change between two states ---

  predicate NotAfter(a: Version, b: Version) { a.node < b.node || (a.node == b.node && a.edges <= b.edges) }

  ghost predicate SameEdgesAt(s: State, t: State, id: Id) {
    forall e: EdgeId | Touches(e, id) :: (e in s.edges <==> e in t.edges) && (e in s.edges ==> s.edges[e] == t.edges[e])
  }

  // If a version is the same then so is what it is the version of
  ghost predicate Follows(s: State, t: State) {
    && s.usedIds <= t.usedIds
    && s.usedStamps <= t.usedStamps
    && (forall id <- t.nodes :: id in s.nodes || id !in s.usedIds)
    && (forall id <- t.nodes | id in s.nodes ::
          && NotAfter(s.nodes[id].version, t.nodes[id].version)
          && (s.nodes[id].version.node == t.nodes[id].version.node ==> s.nodes[id].entity == t.nodes[id].entity)
          && (s.nodes[id].version == t.nodes[id].version ==> SameEdgesAt(s, t, id)))
    && (forall e <- t.edges | t.edges[e].stamp in s.usedStamps :: e in s.edges && s.edges[e] == t.edges[e])
  }

  lemma FollowsIsTransitive(s: State, t: State, u: State)
    requires Consistent(s) && Consistent(t) && Consistent(u)
    requires Follows(s, t) && Follows(t, u)
    ensures Follows(s, u)
  {
    forall id <- u.nodes | id in s.nodes
      ensures NotAfter(s.nodes[id].version, u.nodes[id].version)
      ensures s.nodes[id].version.node == u.nodes[id].version.node ==> s.nodes[id].entity == u.nodes[id].entity
      ensures s.nodes[id].version == u.nodes[id].version ==> SameEdgesAt(s, u, id)
    {
      assert id in t.usedIds && id in t.nodes;
    }
  }

  ghost predicate IsHistory(history: seq<State>) {
    && |history| > 0
    && if |history| == 1 then Consistent(history[0])
       else var before := history[..|history| - 1];
         IsHistory(before) && exists put, from :: Commits(before, put, from, Last(history))
  }

  ghost predicate AllFollow(history: seq<State>) {
    && (forall i | 0 <= i < |history| :: Consistent(history[i]))
    && forall i, j | 0 <= i <= j < |history| :: Follows(history[i], history[j])
  }

  // --- One put ---

  // The rows read for a node being updated or deleted are those of the version in the store
  lemma NodeIsAsRead(history: seq<State>, put: Put, from: Reads, id: Id)
    requires |history| > 0 && AllFollow(history) && CanRead(history, put, from)
    requires id in put.nodes && (put.nodes[id].put.UpdateNode? || put.nodes[id].put.DeleteNode?)
    requires NodeHolds(Last(history), id, WriteFor(history, put, from, id))
    ensures RowsOf(history[from.nodeRowsAt[id]], OfNode(id)) == RowsOf(Last(history), OfNode(id))
  {
    hide AllFollow(), CanRead();
    var c, s := put.nodes[id], Last(history);
    var at := from.nodeRowsAt;
    assert id in at && at[id] < |history| && CallerHadRead(history[at[id]], id, c) by { reveal CanRead(); }
    var before := history[at[id]];
    assert Follows(before, s) && RowsAgree(before) && RowsAgree(s) by { reveal AllFollow(); }
    assert id in s.nodes && s.nodes[id].version.node == c.version.node - 1;
    assert id in before.nodes;
    assert before.nodes[id].entity == s.nodes[id].entity;
  }

  lemma EdgeIsAsRead(history: seq<State>, put: Put, from: Reads, e: EdgeId)
    requires |history| > 0 && AllFollow(history) && CanRead(history, put, from)
    requires e in put.edges && !put.edges[e].CreateEdge? && EdgeHolds(history, Last(history), put, from, e)
    ensures RowsOf(history[from.edgeRowsAt[e]], OfEdgeIn(e)) == RowsOf(Last(history), OfEdgeIn(e))
    ensures RowsOf(history[from.edgeRowsAt[e]], OfEdgeOut(e)) == RowsOf(Last(history), OfEdgeOut(e))
  {
    hide AllFollow(), CanRead();
    var s := Last(history);
    var a, r := from.stampAt[e], from.edgeRowsAt[e] by { reveal CanRead(); }
    assert a <= r < |history| by { reveal CanRead(); }
    assert Follows(history[a], history[r]) && Follows(history[r], s) by { reveal AllFollow(); }
    assert Consistent(history[a]) && Consistent(history[r]) && Consistent(s) by { reveal AllFollow(); }
    assert history[r].edges[e] == s.edges[e];
  }

  // So every row becomes what the new value of its owner needs
  lemma RowsBecomeAsWanted(history: seq<State>, put: Put, from: Reads, t: State, owner: Owner)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    ensures RowsOf(t, owner) ==
      var isPut := match owner
        case OfNode(id) => id in put.nodes && !put.nodes[id].put.NotPut?
        case _ => owner.edge in put.edges;
      if isPut then WantedRows(put, owner) else RowsOf(Last(history), owner)
  {
    var s := Last(history);
    assert Consistent(s);
    assert RowsOf(t, owner) == RowsAfter(RowsOf(s, owner), ReadRows(history, put, from, owner), WantedRows(put, owner)) by { reveal RowsCommit(); }
    hide AllFollow(), CanRead(), Follows(), WriteFor(), Consistent();
    RowsAreAsWanted(RowsOf(s, owner), WantedRows(put, owner));
    match owner {
      case OfNode(id) =>
        if id in put.nodes && !put.nodes[id].put.NotPut? {
          assert NodeHolds(s, id, WriteFor(history, put, from, id)) by { reveal NodesCommit(); }
          if put.nodes[id].put.CreateNode? {
            assert RowsOf(s, owner) == map[] by { reveal WriteFor(), Consistent(); }
          } else {
            NodeIsAsRead(history, put, from, id);
            assert id in from.nodeRowsAt && from.nodeRowsAt[id] < |history| by { reveal CanRead(); }
          }
        }
      case _ =>
        var e := owner.edge;
        if e in put.edges {
          assert EdgeHolds(history, s, put, from, e) by { reveal EdgesCommit(); }
          if put.edges[e].CreateEdge? {
            assert RowsOf(s, owner) == map[] by { reveal Consistent(); }
          } else {
            EdgeIsAsRead(history, put, from, e);
            assert e in from.edgeRowsAt && from.edgeRowsAt[e] < |history| by { reveal CanRead(); }
          }
        }
    }
  }

  lemma NodeRowsAgree(history: seq<State>, put: Put, from: Reads, t: State, id: Id)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    ensures RowsOf(t, OfNode(id)) == if id in t.nodes then t.nodes[id].entity.rows else map[]
  {
    var s := Last(history);
    assert RowsAgree(s);
    RowsBecomeAsWanted(history, put, from, t, OfNode(id));
    hide AllFollow(), CanRead(), Follows(), WriteFor(), RowsOf(), RowsAgree();
    assert RowsOf(s, OfNode(id)) == if id in s.nodes then s.nodes[id].entity.rows else map[] by { reveal RowsAgree(); }
    reveal NodesCommit();
    if id in put.nodes { NodeIsWritten(history, put, from, id); }
  }

  lemma EdgeRowsAgree(history: seq<State>, put: Put, from: Reads, t: State, e: EdgeId)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    ensures RowsOf(t, OfEdgeIn(e)) == if e in t.edges then t.edges[e].entity.rows else map[]
    ensures RowsOf(t, OfEdgeOut(e)) == if e in t.edges then t.edges[e].entity.rows else map[]
  {
    var s := Last(history);
    assert RowsAgree(s);
    RowsBecomeAsWanted(history, put, from, t, OfEdgeIn(e));
    RowsBecomeAsWanted(history, put, from, t, OfEdgeOut(e));
    hide AllFollow(), CanRead(), Follows(), WriteFor(), RowsOf(), RowsAgree();
    assert RowsOf(s, OfEdgeIn(e)) == RowsOf(s, OfEdgeOut(e)) == if e in s.edges then s.edges[e].entity.rows else map[] by { reveal RowsAgree(); }
    reveal EdgesCommit();
  }

  lemma StaysConsistent(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    ensures Consistent(t)
  {
    assert Consistent(Last(history));
    forall id ensures RowsOf(t, OfNode(id)) == if id in t.nodes then t.nodes[id].entity.rows else map[] {
      NodeRowsAgree(history, put, from, t, id);
    }
    forall e
      ensures RowsOf(t, OfEdgeIn(e)) == if e in t.edges then t.edges[e].entity.rows else map[]
      ensures RowsOf(t, OfEdgeOut(e)) == if e in t.edges then t.edges[e].entity.rows else map[]
    {
      EdgeRowsAgree(history, put, from, t, e);
    }
    hide AllFollow(), CanRead(), Follows(), WriteFor(), RowsOf();
    assert forall id <- t.nodes :: id in t.usedIds by { reveal NodesCommit(); }
    assert forall e <- t.edges :: t.edges[e].stamp in t.usedStamps by { reveal EdgesCommit(); }
  }

  lemma NodeIsWritten(history: seq<State>, put: Put, from: Reads, id: Id)
    requires |history| > 0 && id in put.nodes && NodeHolds(Last(history), id, WriteFor(history, put, from, id))
    ensures
      var w, c := WriteFor(history, put, from, id), put.nodes[id];
      && (c.put.CreateNode? ==> w.AddNode?)
      && (c.put.UpdateNode? ==> w.ReplaceNode?)
      && (c.put.DeleteNode? ==> w.RemoveNode?)
      && (c.put.NotPut? ==> !w.AddNode? && !w.ReplaceNode? && !w.RemoveNode?)
      && (c.put.NotPut? && !EdgePutsAt(put, id).NoEdgePuts? ==> w.SetEdgesVersion? || w.CountEdge?)
  {}

  lemma OnlyLaterVersions(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    ensures Follows(Last(history), t)
  {
    var s := Last(history);
    assert Consistent(s);
    hide AllFollow(), CanRead(), RowsAgree();
    reveal NodesCommit(), EdgesCommit();
    forall id <- t.nodes | id in s.nodes
      ensures NotAfter(s.nodes[id].version, t.nodes[id].version)
      ensures s.nodes[id].version.node == t.nodes[id].version.node ==> s.nodes[id].entity == t.nodes[id].entity
      ensures s.nodes[id].version == t.nodes[id].version ==> SameEdgesAt(s, t, id)
    {
      if id in put.nodes { NodeIsWritten(history, put, from, id); }
      if s.nodes[id].version == t.nodes[id].version {
        assert id in put.nodes ==> EdgePutsAt(put, id).NoEdgePuts?;
        forall e: EdgeId | Touches(e, id) ensures e !in put.edges {}
      }
    }
  }

  // --- Any number of puts ---

  lemma HistoryIsConsistent(history: seq<State>)
    requires IsHistory(history)
    ensures AllFollow(history)
  {
    if |history| > 1 {
      var before, t := history[..|history| - 1], Last(history);
      HistoryIsConsistent(before);
      var put, from :| Commits(before, put, from, t);
      StaysConsistent(before, put, from, t);
      OnlyLaterVersions(before, put, from, t);
      forall i, j | 0 <= i <= j < |history| ensures Follows(history[i], history[j]) {
        if i < j == |history| - 1 {
          assert Follows(before[i], Last(before));
          FollowsIsTransitive(before[i], Last(before), t);
        }
      }
    }
  }

  // No put leaves an edge without its nodes, unless it deletes a node that the caller
  // asked not to be protected
  lemma EdgesKeepTheirNodes(history: seq<State>, put: Put, from: Reads, t: State)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    requires EdgesHaveNodes(Last(history))
    requires forall id <- put.nodes :: !(put.nodes[id].put.DeleteNode? && put.nodes[id].isUnprotected)
    ensures EdgesHaveNodes(t)
  {
    var s := Last(history);
    forall e <- t.edges, id | Touches(e, id) ensures id in t.nodes {
      assert e in put.edges || e in s.edges by { reveal EdgesCommit(); }
      if id in put.nodes {
        var c := put.nodes[id];
        assert NodeHolds(s, id, WriteFor(history, put, from, id)) by { reveal NodesCommit(); }
        if c.put.DeleteNode? { DeletedNodeHasNoEdges(history, put, from, t, id, e); }
        assert id in t.nodes by { reveal NodesCommit(); NodeIsWritten(history, put, from, id); }
      } else {
        assert id in t.nodes by { reveal NodesCommit(); }
      }
    }
  }

  lemma DeletedNodeHasNoEdges(history: seq<State>, put: Put, from: Reads, t: State, id: Id, e: EdgeId)
    requires |history| > 0 && AllFollow(history) && Commits(history, put, from, t)
    requires id in put.nodes && put.nodes[id].put.DeleteNode? && !put.nodes[id].isUnprotected
    requires Touches(e, id)
    ensures e !in t.edges
  {
    var s := Last(history);
    var a, r := from.versionAt[id], from.edgesAt[id];
    assert Follows(history[a], history[r]) && Follows(history[r], s) && Consistent(history[a]) && Consistent(history[r]);
    assert NodeHolds(s, id, WriteFor(history, put, from, id)) by { reveal NodesCommit(); }
    hide AllFollow(), CanRead(), Consistent();
    assert !HasOtherEdges(history[r], put, id) && !EdgePutsAt(put, id).SomeAdded?;
    assert history[a].nodes[id].version == s.nodes[id].version;
    assert id in history[r].nodes by { reveal Consistent(); }
    assert SameEdgesAt(history[r], s, id);
    reveal EdgesCommit();
  }

  lemma EdgesAlwaysHaveNodes(history: seq<State>)
    requires IsHistory(history) && EdgesHaveNodes(history[0])
    requires NoneUnprotected(history)
    ensures EdgesHaveNodes(Last(history))
  {
    if |history| > 1 {
      var before := history[..|history| - 1];
      HistoryIsConsistent(before);
      EdgesAlwaysHaveNodes(before);
      var put, from :| Commits(before, put, from, Last(history))
        && forall id <- put.nodes :: !(put.nodes[id].put.DeleteNode? && put.nodes[id].isUnprotected);
      EdgesKeepTheirNodes(before, put, from, Last(history));
    }
  }

  // The puts that made the history delete no node that is unprotected
  ghost predicate NoneUnprotected(history: seq<State>) {
    |history| > 1 ==>
      var before := history[..|history| - 1];
      && NoneUnprotected(before)
      && exists put, from :: Commits(before, put, from, Last(history))
           && forall id <- put.nodes :: !(put.nodes[id].put.DeleteNode? && put.nodes[id].isUnprotected)
  }

  // If a put commits, any node it updates or deletes, or checks, is still as it was at any
  // time that the store held the version that the put is based on. If the node's edges are
  // checked, then so are they.
  lemma StaleVersionIsRefused(history: seq<State>, put: Put, from: Reads, t: State, id: Id, i: nat)
    requires IsHistory(history) && Commits(history, put, from, t)
    requires id in put.nodes && !put.nodes[id].put.CreateNode? && i < |history| && id in history[i].nodes
    requires put.nodes[id].put.NotPut? ==> put.nodes[id].isChecked
    requires
      var c, v := put.nodes[id], history[i].nodes[id].version;
      && v.node == (if c.put.NotPut? then c.version.node else c.version.node - 1)
      && (c.isChecked ==> v.edges == c.version.edges)
    ensures
      var s := Last(history);
      && id in s.nodes && s.nodes[id].entity == history[i].nodes[id].entity
      && (put.nodes[id].isChecked ==> SameEdgesAt(history[i], s, id))
  {
    HistoryIsConsistent(history);
    var s := Last(history);
    assert Follows(history[i], s);
    assert NodeHolds(s, id, WriteFor(history, put, from, id)) by { reveal NodesCommit(); }
    hide AllFollow(), CanRead();
  }

  // --- Why the rules are needed ---

  // Edge updates that only checked that the rows they change exist, as they used to, could
  // both commit, though the second had read the rows before the first. Here one changes
  // property 1 and the other property 2, and the rows end up as neither wanted.
  lemma StampIsNeeded()
    ensures
      var before: Rows := map[1 := 10, 2 := 20];
      var first: Rows := map[1 := 11, 2 := 20];
      var second: Rows := map[1 := 10, 2 := 21];
      && RowsHold(before, before, first)
      && RowsHold(RowsAfter(before, before, first), before, second)
      && RowsAfter(RowsAfter(before, before, first), before, second) == map[1 := 11, 2 := 21]
  {
  }

  lemma Extend(history: seq<State>, put: Put, from: Reads, t: State)
    requires IsHistory(history) && Commits(history, put, from, t)
    ensures IsHistory(history + [t])
  {
    var longer := history + [t];
    assert longer[..|longer| - 1] == history && Last(longer) == t;
    assert Commits(longer[..|longer| - 1], put, from, Last(longer));
  }

  // A node with an edge can be deleted if the caller asks for no protection. This also
  // shows that a history of puts that commit exists.
  lemma UnprotectedDeleteLeavesAnEdge(e: EdgeId, thing: Entity) returns (history: seq<State>)
    requires e.inId == e.outId
    ensures IsHistory(history) && |history| == 4
    ensures EdgesHaveNodes(history[2]) && !EdgesHaveNodes(history[3])
  {
    var id := e.inId;
    var none := Reads(map[], map[], map[], map[], map[]);
    var s0 := State(map[], map[], map[], {}, {});
    var node0 := StoredNode(Version(0, 0), thing);
    var s1 := State(map[id := node0], map[], map[OfNode(id) := thing.rows], {id}, {0});
    var s2 := State(map[id := node0.(version := Version(0, 1))], map[e := StoredEdge(1, thing)],
      map[OfNode(id) := thing.rows, OfEdgeIn(e) := thing.rows, OfEdgeOut(e) := thing.rows], {id}, {0, 1});
    var s3 := State(map[], map[e := StoredEdge(1, thing)], map[OfEdgeIn(e) := thing.rows, OfEdgeOut(e) := thing.rows], {id}, {0, 1, 2});
    var create := Put.Put(map[id := NodeChange(CreateNode, Version(0, 0), thing, false, false)], map[], 0);
    var connect := Put.Put(map[id := NodeChange(NotPut, Version(0, 0), thing, false, true)], map[e := CreateEdge(thing)], 1);
    var remove := Put.Put(map[id := NodeChange(DeleteNode, Version(1, 0), thing, false, true)], map[], 2);
    var read := Reads(map[id := 2], map[id := 2], map[id := 2], map[], map[]);
    assert Commits([s0], create, none, s1) by { reveal NodesCommit(), EdgesCommit(), RowsCommit(); }
    assert Commits([s0, s1], connect, none, s2) by {
      assert Touches(e, id);
      reveal NodesCommit(), EdgesCommit(), RowsCommit();
    }
    assert Commits([s0, s1, s2], remove, read, s3) by { reveal NodesCommit(), EdgesCommit(), RowsCommit(); }
    assert IsHistory([s0]);
    Extend([s0], create, none, s1);
    assert [s0] + [s1] == [s0, s1];
    Extend([s0, s1], connect, none, s2);
    assert [s0, s1] + [s2] == [s0, s1, s2];
    Extend([s0, s1, s2], remove, read, s3);
    history := [s0, s1, s2] + [s3];
    assert e in s3.edges && id !in s3.nodes;
  }

  // What each cardinality is called is what it allows
  lemma EdgeCountsAreChecked(count: nat)
    ensures CheckEdgeCount(ZeroOrOne, count).Allowed? <==> 0 <= count <= 1
    ensures CheckEdgeCount(ZeroOrMany, count).Allowed?
    ensures CheckEdgeCount(One, count).Allowed? <==> count == 1
    ensures CheckEdgeCount(OneOrMany, count).Allowed? <==> 1 <= count
    // One edge more, or fewer, is in the right direction
    ensures forall c: Cardinality :: CheckEdgeCount(c, count).TooMany? ==> count > 1
    ensures forall c: Cardinality :: CheckEdgeCount(c, count).TooFew? ==> count == 0
  {
  }
}
