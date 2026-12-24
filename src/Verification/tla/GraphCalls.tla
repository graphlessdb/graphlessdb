----------------------------- MODULE GraphCalls -----------------------------
(* The requests that a call to a graph makes to its store, while other calls write. A put reads what it needs for each   *)
(* node and then for each edge, all nodes at once and all edges at once, and then makes one write, which the store does   *)
(* completely or not at all. A query reads a page of an index or of the table, and then perhaps the nodes that it leads   *)
(* to. StoreCalls.tla has what the store does for each request, and Graph.dfy and GraphPages.dfy prove more of the result.*)
(* It is of RDFTripleGraphQueryService, RowPages and GraphQueryServiceExtensions.                                         *)
EXTENDS Integers, Sequences, FiniteSets
CONSTANTS
  Keys,     \* Of rows. Those of one query are in order.
  Callers, MaxCalls,
  HasLag,   \* Whether there are reads that can lag, so that what the rows were is kept
  Rank,     \* Of each key: the order of rows of different queries. Two rows for the same edge have the same.
  Owner,    \* Of each key: the key of the row of the node that it belongs to
  RowsOf,   \* Of each content of a node or edge: the keys of the rows for its properties
  Most,     \* How many rows of properties are asked for at once
  Design

(* Design: "Fixed", or what must not be done. "RowsFirst": an edge's rows are read before its stamp. "EdgesFirst": the    *)
(* version of a node to delete is read after its edges. "NoRecheck": rows of an index are believed. "Bug149": an edge that was not there *)
(* when its stamp was read is updated or deleted if it is there later. "Bug150": a node is returned for a row that is in  *)
(* the table, although the node may have changed between reading the two.                                                 *)
VARIABLES table, ever, calls, begun
vars == <<table, ever, calls, begun>>

(* A row is its content, and the two numbers of its version, or -1 if it has none *)
None == <<0, 0, 0>>
Any == -2
Idle == [at |-> "idle"]
Smaller(a, b) == IF a < b THEN a ELSE b
ToSet(s) == {s[i] : i \in DOMAIN s}

(* What each row has been is kept, as reads can lag, and what it has been during each call *)
SetTable(new) == table' = new /\ ever' = IF HasLag THEN [k \in Keys |-> ever[k] \cup {new[k]}] ELSE ever
SetCall(c, call, new) ==
  calls' = [d \in Callers |->
    LET next == IF d = c THEN call ELSE calls[d] IN
    IF next.at = "idle" \/ ~HasLag THEN next ELSE [next EXCEPT !.seen = [k \in Keys |-> @[k] \cup {new[k]}]]]
Goes(c, call) == SetCall(c, call, table) /\ UNCHANGED <<table, ever, begun>>
Seen == [k \in Keys |-> {table[k]}]
Begins(c, call) ==
  /\ calls[c].at = "idle" /\ begun < MaxCalls /\ begun' = begun + 1
  /\ SetCall(c, call, table) /\ UNCHANGED <<table, ever>>

---------------------------------------------------------------------------
(* The answer to a query: rows in order, and whether there are more, which there are only if as many as were asked for   *)
(* were found, except that calls which read every row could be given fewer. The index lags, and so can each of its rows.  *)
Before(forward, a, b) == IF forward THEN a < b ELSE a > b
IsAnswer(wanted, after, limit, forward, lags, items, more) ==
  LET rest == {k \in wanted : after = 0 \/ Before(forward, after, k)}
      has == {items[i][1] : i \in DOMAIN items}
      passed == IF more THEN {k \in rest : ~Before(forward, items[Len(items)][1], k)} ELSE rest
  IN  /\ Len(items) <= limit /\ (more => Len(items) = limit \/ (limit = Most /\ items # <<>>))
      /\ \A i, j \in DOMAIN items : i < j => Before(forward, items[i][1], items[j][1])
      /\ has \subseteq rest
      /\ \A i \in DOMAIN items : items[i][2] # None /\ items[i][2] \in (IF lags THEN ever[items[i][1]] ELSE {table[items[i][1]]})
      /\ ~lags => /\ \A k \in passed \ has : table[k] = None
                  /\ more => \E k \in rest \ passed : table[k] # None

---------------------------------------------------------------------------
(* A put. Each part is a node or an edge. For a node:                                                                     *)
(*   op: "create", "update", "delete", or "none" if only its edges are put or checked. touch: what is put of its edges    *)
(*   node, edges: the version that the caller gave. checked, unprotected: what the caller asked for about its edges       *)
(*   sides: its edges in each direction. own: those that are put. props: its rows. want: those that it is to have         *)
(* For an edge:                                                                                                           *)
(*   keys: its two rows. sides: the rows of properties for all edges of that type of each of its nodes                    *)
(*   pairs: which of those are for the edge, and the same row of the other node. extra: rows that are only added          *)
NodeStart == [at |-> "node", stored |-> None, after |-> <<0, 0>>, side |-> <<"ask", "ask">>, found |-> {}, stamps |-> <<None, None>>]
IsProtectedDelete(p) == p.op = "delete" /\ ~p.unprotected
IsStale(p, stored) == stored = None \/ stored[2] # p.node - 1 \/ (p.checked /\ stored[3] # p.edges)
Fails(p, s) ==
  CASE p.op = "create" -> p.checked
    [] p.op = "update" -> FALSE
    [] p.op = "delete" -> p.touch = "adds" \/ (~p.unprotected /\ (IsStale(p, s.stored) \/ "found" \in ToSet(s.side)))
    [] p.op = "none"   -> p.touch # "none" /\ ~p.checked /\ ~p.unprotected
Decided(p, s) == [s EXCEPT !.after = <<0, 0>>, !.at = IF Fails(p, s) THEN "failed" ELSE IF p.op \in {"update", "delete"} THEN "rows" ELSE "ready"]
FirstRead == IF Design = "RowsFirst" THEN "rows" ELSE "stamps"
Started(p) ==
  IF p.type = "edge" THEN [NodeStart EXCEPT !.at = IF p.op = "create" THEN "ready" ELSE FirstRead]
  ELSE IF IsProtectedDelete(p) THEN [NodeStart EXCEPT !.at = IF Design = "EdgesFirst" THEN "sides" ELSE "version"]
  ELSE Decided(p, NodeStart)

(* Edges are not begun until every node is ready. All of a kind finish what they began, even if one has failed. *)
Settled(call) ==
  LET is(type) == {i \in DOMAIN call.parts : call.parts[i].type = type}
      over(ps) == \A i \in ps : call.state[i].at \in {"ready", "failed"}
      failed(ps) == \E i \in ps : call.state[i].at = "failed"
  IN  CASE ~over(is("node")) -> call
        [] failed(is("node")) -> [call EXCEPT !.at = "refused"]
        [] over(is("edge")) -> [call EXCEPT !.at = IF failed(is("edge")) THEN "refused" ELSE "writing"]
        [] OTHER -> [call EXCEPT !.at = "edges"]
BeginPut(c, parts) ==
  Begins(c, Settled([at |-> "nodes", kind |-> "put", parts |-> parts, state |-> [i \in DOMAIN parts |-> Started(parts[i])], seen |-> Seen]))
IsAt(c, i, type, at) ==
  /\ calls[c].at = type /\ calls[c].kind = "put" /\ i \in DOMAIN calls[c].parts
  /\ calls[c].parts[i].type = (IF type = "nodes" THEN "node" ELSE "edge") /\ calls[c].state[i].at = at
PartGoes(c, i, s) == Goes(c, Settled([calls[c] EXCEPT !.state[i] = s]))
Part(c, i) == calls[c].parts[i]
State(c, i) == calls[c].state[i]

(* The version of a node to be deleted *)
ReadVersion(c, i) ==
  /\ IsAt(c, i, "nodes", "version")
  /\ LET s == [State(c, i) EXCEPT !.stored = table[Part(c, i).key]] IN
     PartGoes(c, i, IF IsStale(Part(c, i), s.stored) \/ Design = "EdgesFirst" THEN Decided(Part(c, i), s) ELSE [s EXCEPT !.at = "sides"])

(* Whether it has other edges, in each direction. One more than those that are put is enough to know. *)
EdgesAsked(p) == Cardinality({Rank[k] : k \in p.own}) + 1
ReadEdges(c, i, d, items, more) ==
  /\ IsAt(c, i, "nodes", "sides") /\ State(c, i).side[d] = "ask"
  /\ LET p == Part(c, i)
         s == State(c, i)
         side == IF \E j \in DOMAIN items : items[j][1] \notin p.own THEN "found" ELSE IF more THEN "ask" ELSE "end"
         next == [s EXCEPT !.side[d] = side, !.after[d] = IF items = <<>> THEN @ ELSE items[Len(items)][1]]
     IN  /\ IsAnswer(p.sides[d], s.after[d], EdgesAsked(p), TRUE, FALSE, items, more)
         /\ PartGoes(c, i, IF "ask" \in ToSet(next.side) THEN next
                           ELSE IF Design = "EdgesFirst" THEN [next EXCEPT !.at = "version"] ELSE Decided(p, next))

(* The rows for a node's properties *)
ReadRows(c, i, items, more) ==
  /\ IsAt(c, i, "nodes", "rows")
  /\ LET s == State(c, i) IN
     /\ IsAnswer(Part(c, i).props, s.after[1], Most, TRUE, FALSE, items, more)
     /\ PartGoes(c, i, [s EXCEPT !.found = @ \cup ToSet(items), !.after[1] = IF more THEN items[Len(items)][1] ELSE @,
                                 !.at = IF more THEN "rows" ELSE "ready"])

(* Both rows of an edge, whose version is a stamp that is new whenever they are written. If it is not there, it cannot be *)
(* updated or deleted, even if another call creates it before the write.                                                  *)
ReadStamps(c, i) ==
  /\ IsAt(c, i, "edges", "stamps")
  /\ LET stamps == [d \in 1..2 |-> table[Part(c, i).keys[d]]] IN
     PartGoes(c, i, [State(c, i) EXCEPT !.stamps = stamps, !.at = CASE None \in ToSet(stamps) /\ Design # "Bug149" -> "failed"
                                                                    [] Design = "RowsFirst" -> "ready"
                                                                    [] OTHER -> "rows"])

(* The rows for an edge's properties are read from both of its nodes at once, until all of those of either have been. *)
(* Those that the other node must have, and were not found, are read last.                                             *)
RowsAreRead == IF Design = "RowsFirst" THEN "stamps" ELSE "ready"
Unread(p, s) == LET known == {row[1] : row \in s.found} IN {pair[2] : pair \in {q \in p.pairs : q[1] \in known}} \ known
ReadSide(c, i, d, items, more) ==
  /\ IsAt(c, i, "edges", "rows") /\ State(c, i).side[d] = "ask"
  /\ LET p == Part(c, i)
         s == State(c, i)
         mine == {row \in ToSet(items) : \E pair \in p.pairs : pair[1] = row[1]}
         next == [s EXCEPT !.side[d] = IF more THEN "more" ELSE "end", !.after[d] = IF more THEN items[Len(items)][1] ELSE @, !.found = @ \cup mine]
     IN  /\ IsAnswer(p.sides[d], s.after[d], Most, TRUE, FALSE, items, more)
         /\ PartGoes(c, i, CASE "ask" \in ToSet(next.side) -> next
                             [] ToSet(next.side) = {"more"} -> [next EXCEPT !.side = <<"ask", "ask">>]
                             [] ToSet(next.side) = {"end"} \/ Unread(p, next) = {} -> [next EXCEPT !.at = RowsAreRead]
                             [] OTHER -> [next EXCEPT !.at = "rest"])
ReadRest(c, i) ==
  /\ IsAt(c, i, "edges", "rest")
  /\ LET s == State(c, i) IN
     PartGoes(c, i, [s EXCEPT !.at = RowsAreRead, !.found = @ \cup {row \in {<<k, table[k]>> : k \in Unread(Part(c, i), s)} : row[2] # None}])

(* What is written: the key, what the row must be (whether it is there, and its version) and what is done *)
Write(key, condition, do, row) == [key |-> key, condition |-> condition, do |-> do, row |-> row]
Absent == <<0, 0, 0>>
There == <<1, Any, Any>>
VersionIs(stamp) == IF stamp = None \/ stamp[2] = -1 THEN There ELSE <<1, stamp[2], stamp[3]>>
Adds(rows) == {Write(row[1], Absent, "put", row[2]) : row \in rows}
Changes(found, want) ==
  LET keys(rows) == {row[1] : row \in rows} IN
  {Write(row[1], IF row[1] \in keys(found) THEN There ELSE Absent, "put", row[2]) : row \in want \ found}
    \cup {Write(k, There, "remove", None) : k \in keys(found) \ keys(want)}
NodeWrites(p, s) ==
  LET edges == IF p.checked THEN p.edges ELSE Any
      row == <<p.content, p.node, p.edges>>
  IN  CASE p.op = "create" -> {Write(p.key, Absent, "put", row)} \cup Adds(p.want) \cup Adds(p.extra)
        [] p.op = "update" -> {Write(p.key, <<1, p.node - 1, edges>>, "put", row)} \cup Changes(s.found, p.want) \cup Adds(p.extra)
        [] p.op = "delete" -> {Write(p.key, <<1, p.node - 1, IF p.unprotected THEN edges ELSE s.stored[3]>>, "remove", None)}
                                \cup Changes(s.found, {}) \cup Adds(p.extra)
        [] p.op = "none"   ->
             IF p.touch = "none" THEN (IF p.checked THEN {Write(p.key, <<1, p.node, p.edges>>, "check", None)} ELSE {})
             ELSE IF p.checked THEN {Write(p.key, <<1, p.node, p.edges>>, "edges", <<0, 0, p.edges + 1>>)}
             ELSE {Write(p.key, There, "count", None)}
EdgeWrites(p, s, stamp) ==
  LET row == <<p.content, stamp[1], stamp[2]>> IN
  CASE p.op = "create" -> {Write(p.keys[d], Absent, "put", row) : d \in 1..2} \cup Adds(p.want)
    [] p.op = "update" -> {Write(p.keys[d], VersionIs(s.stamps[d]), "put", row) : d \in 1..2} \cup Changes(s.found, p.want)
    [] p.op = "delete" -> {Write(p.keys[d], VersionIs(s.stamps[d]), "remove", None) : d \in 1..2} \cup Changes(s.found, {}) \cup Adds(p.extra)
WritesOf(call, stamps) ==
  UNION {IF call.parts[i].type = "node" THEN NodeWrites(call.parts[i], call.state[i]) ELSE EdgeWrites(call.parts[i], call.state[i], stamps[i]) :
         i \in DOMAIN call.parts}

Holds(w) ==
  LET row == table[w.key] IN
  IF w.condition = Absent THEN row = None
  ELSE row # None /\ (w.condition[2] \in {Any, row[2]}) /\ (w.condition[3] \in {Any, row[3]})
After(k, writes) ==
  LET own == {w \in writes : w.key = k} IN
  IF own = {} THEN table[k]
  ELSE LET w == CHOOSE w \in own : TRUE IN
       CASE w.do = "put" -> w.row
         [] w.do = "remove" -> None
         [] w.do = "check" -> table[k]
         [] w.do = "edges" -> [table[k] EXCEPT ![3] = w.row[3]]
         [] w.do = "count" -> [table[k] EXCEPT ![3] = @ + 1]
Commit(c, stamps) ==
  /\ calls[c].at = "writing" /\ UNCHANGED begun
  /\ LET writes == WritesOf(calls[c], stamps)
         ok == \A w \in writes : Holds(w)
         new == IF ok THEN [k \in Keys |-> After(k, writes)] ELSE table
     IN SetTable(new) /\ SetCall(c, [calls[c] EXCEPT !.at = IF ok THEN "written" ELSE "conflict"], new)

---------------------------------------------------------------------------
(* A page. There is a group of queries for each node whose edges are read, or one group for an index. The rows of a group *)
(* are merged, and those of each group follow those of the one before. The cursor is the rank of a row of the first group.*)
(* A query has the rows that it wants, where it can start, which includes the rows of other partitions, the rank that all  *)
(* of those are after, and which contents fit if the keys do not say all.                                                 *)
QueryStart(q, cursor, forward) ==
  LET here == {k \in q.starts : Rank[k] = cursor} IN
  [after |-> IF here = {} THEN 0 ELSE CHOOSE k \in here : TRUE,
   at |-> IF cursor # 0 /\ here = {} /\ (cursor < q.low) # forward THEN "read" ELSE "ask", found |-> <<>>, more |-> FALSE]

RECURSIVE Flat(_), Sorted(_, _)
Flat(ss) == IF ss = <<>> THEN <<>> ELSE Head(ss) \o Flat(Tail(ss))
(* The first of those with the same rank is kept *)
Sorted(rows, forward) ==
  IF rows = <<>> THEN <<>>
  ELSE LET best == CHOOSE i \in DOMAIN rows : \A j \in DOMAIN rows :
             Before(forward, Rank[rows[i][1]], Rank[rows[j][1]]) \/ (Rank[rows[i][1]] = Rank[rows[j][1]] /\ i <= j)
           rank == Rank[rows[best][1]]
       IN  <<rows[best]>> \o Sorted(SelectSeq(rows, LAMBDA row : Rank[row[1]] # rank), forward)
Cut(rows, limit) == SubSeq(rows, 1, Smaller(Len(rows), limit))
GroupPage(call, g) ==
  LET queries == call.state[g]
      rows == Sorted(Flat([i \in DOMAIN queries |-> queries[i].found]), call.forward)
  IN  [rows |-> Cut(rows, call.limit), more |-> Len(rows) > call.limit \/ \E i \in DOMAIN queries : queries[i].more]
PageOf(call) ==
  LET pages == [g \in DOMAIN call.groups |-> GroupPage(call, g)]
      rows == Flat([g \in DOMAIN pages |-> pages[g].rows])
  IN  [rows |-> Cut(rows, call.limit), more |-> Len(rows) > call.limit \/ \E g \in DOMAIN pages : pages[g].more]

(* What comes next once the page is read. "copies": the rows of the index are nodes, and are returned. "type": those      *)
(* nodes are read from the table. "value": rows of properties, for which the nodes are read. "edges": rows of edges.      *)
RECURSIVE Owners(_)
Owners(rows) == IF rows = <<>> THEN <<>> ELSE LET o == Owner[rows[1][1]] IN <<o>> \o SelectSeq(Owners(Tail(rows)), LAMBDA p : p # o)
HasRow(call, k) == LET node == call.nodes[Owner[k]] IN node # None /\ k \in RowsOf[node[1]]
RowKeys(call) == {row[1] : row \in ToSet(call.page.rows)}
Doubtful(call) == {Owner[k] : k \in {j \in RowKeys(call) : ~HasRow(call, j)}}
Unknown(call) == {k \in RowKeys(call) : call.nodes[Owner[k]] # None /\ ~HasRow(call, k)}
Checked(call) == IF Unknown(call) = {} \/ Design = "NoRecheck" THEN [call EXCEPT !.at = "found"] ELSE [call EXCEPT !.at = "stored"]
PageSettled(call) ==
  IF \E g \in DOMAIN call.state : \E i \in DOMAIN call.state[g] : call.state[g][i].at = "ask" THEN call
  ELSE [call EXCEPT !.page = PageOf(call),
                    !.at = IF PageOf(call).rows = <<>> \/ call.mode \in {"edges", "copies"} THEN "found" ELSE "owners"]
BeginPage(c, mode, groups, cursor, forward, limit, consistent) ==
  Begins(c, PageSettled([at |-> "paging", kind |-> "page", mode |-> mode, groups |-> groups, cursor |-> cursor, forward |-> forward, limit |-> limit,
    consistent |-> consistent, page |-> [rows |-> <<>>, more |-> FALSE], nodes |-> [k \in Keys |-> None], kept |-> {}, seen |-> Seen,
    state |-> [g \in DOMAIN groups |-> [i \in DOMAIN groups[g] |-> QueryStart(groups[g][i], IF g = 1 THEN cursor ELSE 0, forward)]]]))
Lags(call) == call.mode # "edges" \/ ~call.consistent
ReadPage(c, g, i, items, more) ==
  /\ calls[c].at = "paging" /\ g \in DOMAIN calls[c].groups /\ i \in DOMAIN calls[c].groups[g]
  /\ LET call == calls[c]
         q == call.groups[g][i]
         s == call.state[g][i]
         found == s.found \o SelectSeq(items, LAMBDA row : ~q.filtered \/ row[2][1] \in q.fits)
         \* There may be more, but not that fit, so there is a next page only if one too many was found
         readOn == q.filtered /\ more /\ Len(found) <= call.limit
     IN  /\ s.at = "ask" /\ IsAnswer(q.wanted, s.after, call.limit, call.forward, Lags(call), items, more)
         /\ Goes(c, PageSettled([call EXCEPT !.state[g][i] =
              [after |-> IF items = <<>> THEN s.after ELSE items[Len(items)][1], at |-> IF readOn THEN "ask" ELSE "read",
               found |-> found, more |-> ~q.filtered /\ more]]))

(* The nodes that the rows are of. Those which do not have the row that led to them are read again, if the first read      *)
(* could lag, and then rows that they should not have are, in case an earlier version of the library wrote them. If any    *)
(* are there, their nodes are read once more, as a node has had its rows for as long as its version is the same.          *)
IsRead(keys, values, lags) == \A k \in keys : values[k] \in (IF lags THEN ever[k] ELSE {table[k]})
ReadOwners(c, values) ==
  /\ calls[c].at = "owners"
  /\ LET call == calls[c]
         keys == ToSet(Owners(call.page.rows))
         next == [call EXCEPT !.nodes = [k \in Keys |-> IF k \in keys THEN values[k] ELSE None]]
     IN  /\ IsRead(keys, values, ~call.consistent)
         /\ Goes(c, IF call.mode = "type" THEN [next EXCEPT !.at = "found"]
                    ELSE IF ~call.consistent /\ Doubtful(next) # {} /\ Design # "NoRecheck" THEN [next EXCEPT !.at = "again"] ELSE Checked(next))
ReadAgain(c) ==
  /\ calls[c].at = "again"
  /\ Goes(c, Checked([calls[c] EXCEPT !.nodes = [k \in Keys |-> IF k \in Doubtful(calls[c]) THEN table[k] ELSE @[k]]]))
ReadStored(c) ==
  /\ calls[c].at = "stored"
  /\ LET kept == {k \in Unknown(calls[c]) : table[k] # None} IN
     Goes(c, [calls[c] EXCEPT !.at = IF kept = {} \/ Design = "Bug150" THEN "found" ELSE "last", !.kept = kept])
ReadLast(c) ==
  /\ calls[c].at = "last"
  /\ LET call == calls[c]
         owners == {Owner[k] : k \in call.kept}
     IN  Goes(c, [call EXCEPT !.at = "found", !.nodes = [k \in Keys |-> IF k \in owners THEN table[k] ELSE @[k]],
                              !.kept = {k \in @ : table[Owner[k]][2] = call.nodes[Owner[k]][2]}])
(* Each row of the page, with the node that is returned for it, if any *)
NodeOf(call, row) ==
  CASE call.mode \in {"copies", "edges"} -> row[2]
    [] call.mode = "type" -> call.nodes[Owner[row[1]]]
    [] OTHER -> IF HasRow(call, row[1]) \/ row[1] \in call.kept \/ Design = "NoRecheck" THEN call.nodes[Owner[row[1]]] ELSE None
Result(call) == SelectSeq([i \in DOMAIN call.page.rows |-> <<call.page.rows[i][1], NodeOf(call, call.page.rows[i])>>], LAMBDA e : e[2] # None)

---------------------------------------------------------------------------
(* Some nodes or edges, whose keys are known. It fails if any must be there and is not. *)
BeginGet(c, keys, must, consistent) ==
  Begins(c, [at |-> IF keys = <<>> THEN "got" ELSE "getting", kind |-> "get", keys |-> keys, must |-> must, consistent |-> consistent,
             got |-> [k \in Keys |-> None], seen |-> Seen])
Get(c, values) ==
  /\ calls[c].at = "getting" /\ IsRead(ToSet(calls[c].keys), values, ~calls[c].consistent)
  /\ Goes(c, [calls[c] EXCEPT !.got = [k \in Keys |-> IF k \in ToSet(calls[c].keys) THEN values[k] ELSE None],
              !.at = IF calls[c].must /\ \E k \in ToSet(calls[c].keys) : values[k] = None THEN "missing" ELSE "got"])

(* Every row of the graph is removed. Each partition of the index is read until nothing is found, or there are no more. *)
BeginClear(c, partitions) ==
  Begins(c, [at |-> "clearing", kind |-> "clear", partitions |-> partitions, removed |-> {}, seen |-> Seen,
             state |-> [p \in DOMAIN partitions |-> [at |-> "ask", found |-> {}, more |-> FALSE]]])
Cleared(call) == IF \A p \in DOMAIN call.state : call.state[p].at = "clear" THEN [call EXCEPT !.at = "cleared"] ELSE call
ReadToClear(c, p, items, more) ==
  /\ calls[c].at = "clearing" /\ p \in DOMAIN calls[c].state /\ calls[c].state[p].at = "ask"
  /\ IsAnswer(calls[c].partitions[p], 0, Most, TRUE, TRUE, items, more)
  /\ Goes(c, Cleared([calls[c] EXCEPT !.state[p] = [at |-> IF items = <<>> THEN "clear" ELSE "remove", found |-> {row[1] : row \in ToSet(items)}, more |-> more]]))
RemoveFound(c, p) ==
  /\ calls[c].at = "clearing" /\ p \in DOMAIN calls[c].state /\ calls[c].state[p].at = "remove" /\ UNCHANGED begun
  /\ LET found == calls[c].state[p].found
         new == [k \in Keys |-> IF k \in found THEN None ELSE table[k]]
     IN  /\ SetTable(new)
         /\ SetCall(c, Cleared([calls[c] EXCEPT !.state[p].at = IF calls[c].state[p].more THEN "ask" ELSE "clear", !.removed = @ \cup found]), new)

Finished == {"refused", "written", "conflict", "found", "got", "missing", "cleared"}
Return(c) == calls[c].at \in Finished /\ Goes(c, Idle)

---------------------------------------------------------------------------
Is(c, at, kind) == calls[c].at = at /\ calls[c].kind = kind
(* The edges of one node are in order, and are after the cursor if it is the first node *)
RowsAreInOrder == \A c \in Callers : Is(c, "found", "page") => LET call == calls[c] IN
  /\ Len(call.page.rows) <= call.limit
  /\ \A i, j \in DOMAIN call.page.rows :
       i < j /\ (call.mode = "edges" => Owner[call.page.rows[i][1]] = Owner[call.page.rows[j][1]]) =>
         Before(call.forward, Rank[call.page.rows[i][1]], Rank[call.page.rows[j][1]])
  /\ call.cursor # 0 /\ Len(call.groups) = 1 => \A i \in DOMAIN call.page.rows : Before(call.forward, call.cursor, Rank[call.page.rows[i][1]])
GetsAreRight == \A c \in Callers : calls[c].at \in {"got", "missing"} =>
  /\ \A k \in ToSet(calls[c].keys) : calls[c].got[k] \in (IF calls[c].consistent THEN calls[c].seen ELSE ever)[k]
  /\ calls[c].must => (calls[c].at = "missing") = (\E k \in ToSet(calls[c].keys) : calls[c].got[k] = None)
=============================================================================
