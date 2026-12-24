-------------------------- MODULE TraceGraphCalls --------------------------
(* Whether what the graph did is something that GraphCalls.tla allows. GraphCallTraceTests.cs records runs of it. Each    *)
(* request to the store is a line, and exactly one step of the specification.                                             *)
EXTENDS GraphCalls, TLC
CONSTANTS Runs
VARIABLES run, line

Line == Runs[run][line]
Call(l) == calls[l.by]
ValuesOf(l) == [k \in Keys |-> LET own == {i \in DOMAIN l.keys : l.keys[i] = k} IN IF own = {} THEN None ELSE l.items[CHOOSE i \in own : TRUE]]

(* Another process: a row that an earlier version of the library wrote *)
Other(k, row) == LET new == [table EXCEPT ![k] = row] IN SetTable(new) /\ SetCall(0, Idle, new) /\ UNCHANGED begun

(* A read of rows whose keys are known *)
Read(l) ==
  LET call == Call(l)
      asked(keys, consistent) == ToSet(l.keys) = keys /\ Len(l.keys) = Cardinality(keys) /\ l.consistent = consistent
      isTable == \A i \in DOMAIN l.keys : l.items[i] = table[l.keys[i]]
  IN  \/ /\ call.at \in {"nodes", "edges"} /\ isTable
         /\ \E i \in DOMAIN call.parts :
              \/ call.state[i].at = "version" /\ asked({call.parts[i].key}, TRUE) /\ ReadVersion(l.by, i)
              \/ call.state[i].at = "stamps" /\ asked(ToSet(call.parts[i].keys), TRUE) /\ ReadStamps(l.by, i)
              \/ call.state[i].at = "rest" /\ asked(Unread(call.parts[i], call.state[i]), TRUE) /\ ReadRest(l.by, i)
      \/ call.at = "owners" /\ asked(ToSet(Owners(call.page.rows)), call.consistent) /\ ReadOwners(l.by, ValuesOf(l))
      \/ call.at = "again" /\ asked(Doubtful(call), TRUE) /\ isTable /\ ReadAgain(l.by)
      \/ call.at = "stored" /\ asked(Unknown(call), TRUE) /\ isTable /\ ReadStored(l.by)
      \/ call.at = "last" /\ asked({Owner[k] : k \in call.kept}, TRUE) /\ isTable /\ ReadLast(l.by)
      \/ call.at = "getting" /\ l.keys = call.keys /\ l.consistent = call.consistent /\ Get(l.by, ValuesOf(l))

(* A query. The index cannot be read consistently, whatever is asked for. *)
Query(l) ==
  LET call == Call(l)
      asked(wanted, after, limit) == l.wanted = wanted /\ l.start = after /\ l.limit = limit
      ofRows == ~l.index /\ l.consistent /\ l.forward
  IN  \/ /\ call.at \in {"nodes", "edges"} /\ ofRows
         /\ \E i \in DOMAIN call.parts :
              LET p == call.parts[i]
                  s == call.state[i]
              IN  \/ s.at = "rows" /\ p.type = "node" /\ asked(p.props, s.after[1], Most) /\ ReadRows(l.by, i, l.items, l.more)
                  \/ \E d \in 1..2 :
                       \/ s.at = "sides" /\ asked(p.sides[d], s.after[d], EdgesAsked(p)) /\ ReadEdges(l.by, i, d, l.items, l.more)
                       \/ s.at = "rows" /\ p.type = "edge" /\ asked(p.sides[d], s.after[d], Most) /\ ReadSide(l.by, i, d, l.items, l.more)
      \/ /\ call.at = "paging" /\ l.forward = call.forward /\ l.index = (call.mode # "edges") /\ (~l.index => l.consistent = call.consistent)
         /\ \E g \in DOMAIN call.groups : \E i \in DOMAIN call.groups[g] :
              asked(call.groups[g][i].wanted, call.state[g][i].after, call.limit) /\ ReadPage(l.by, g, i, l.items, l.more)
      \/ /\ call.at = "clearing" /\ l.index /\ l.forward
         /\ \E p \in DOMAIN call.partitions : asked(call.partitions[p], 0, Most) /\ ReadToClear(l.by, p, l.items, l.more)

(* The stamp of each edge is new *)
StampsOf(l, call) ==
  [i \in DOMAIN call.parts |->
    LET own == {w \in l.writes : call.parts[i].type = "edge" /\ w.key = call.parts[i].keys[1] /\ w.do = "put"} IN
    IF own = {} THEN <<0, 0>> ELSE LET w == CHOOSE w \in own : TRUE IN <<w.row[2], w.row[3]>>]
Written(l) ==
  LET call == Call(l) IN
  \/ /\ call.at = "writing" /\ l.atomic
     /\ l.writes = WritesOf(call, StampsOf(l, call))
     /\ \A i \in DOMAIN call.parts : call.parts[i].type = "edge" /\ call.parts[i].op # "delete" =>
          \A row \in ever[call.parts[i].keys[1]] : <<row[2], row[3]>> # StampsOf(l, call)[i]
     /\ Commit(l.by, StampsOf(l, call)) /\ calls'[l.by].at = (IF l.ok THEN "written" ELSE "conflict")
  \/ /\ call.at = "clearing" /\ ~l.atomic /\ l.ok
     /\ \E p \in DOMAIN call.partitions : call.state[p].at = "remove" /\ l.writes = {Write(k, There, "remove", None) : k \in call.state[p].found} /\ RemoveFound(l.by, p)

(* The node or edge was not there, or was not the version that the caller had *)
WasStale(call) == \E i \in DOMAIN call.parts :
  LET p == call.parts[i] IN
  call.state[i].at = "failed" /\ (IF p.type = "edge" THEN TRUE ELSE IsProtectedDelete(p) /\ p.touch # "adds" /\ IsStale(p, call.state[i].stored))
FirstRow(call) == IF call.page.rows = <<>> THEN 0 ELSE call.page.rows[1][1]
LastRow(call) == IF call.page.rows = <<>> THEN 0 ELSE call.page.rows[Len(call.page.rows)][1]

Step(l) ==
  CASE l.kind = "Other"      -> Other(l.key, l.row)
    [] l.kind = "BeginPut"   -> BeginPut(l.by, l.parts)
    [] l.kind = "BeginPage"  -> BeginPage(l.by, l.mode, l.groups, l.cursor, l.forward, l.limit, l.consistent)
    [] l.kind = "BeginGet"   -> BeginGet(l.by, l.keys, l.must, l.consistent)
    [] l.kind = "BeginClear" -> BeginClear(l.by, l.partitions)
    [] l.kind = "Read"       -> Call(l).at # "idle" /\ Read(l)
    [] l.kind = "Query"      -> Call(l).at # "idle" /\ Query(l)
    [] l.kind = "Write"      -> Call(l).at # "idle" /\ Written(l)
    [] l.kind = "Wrote"      -> Call(l).at = "written" /\ Return(l.by)
    [] l.kind = "Failed"     -> /\ Call(l).at \in {"refused", "conflict"} /\ Return(l.by)
                                /\ IF l.isConflict THEN Call(l).at = "conflict" \/ WasStale(Call(l)) ELSE Call(l).at = "refused"
    [] l.kind = "Page"       -> /\ Call(l).at = "found"
                                /\ l.items = (IF Call(l).mode = "edges" THEN [i \in DOMAIN Result(Call(l)) |-> Result(Call(l))[i][1]] ELSE Result(Call(l))) /\ l.more = Call(l).page.more
                                /\ l.first = FirstRow(Call(l)) /\ l.last = LastRow(Call(l)) /\ Return(l.by)
    [] l.kind = "Got"        -> /\ Call(l).at = "got" /\ l.contents = [i \in DOMAIN Call(l).keys |-> Call(l).got[Call(l).keys[i]][1]] /\ Return(l.by)
    [] l.kind = "NotFound"   -> Call(l).at = "missing" /\ Return(l.by)
    [] l.kind = "Cleared"    -> Call(l).at = "cleared" /\ Return(l.by)

TraceInit ==
  /\ run \in DOMAIN Runs /\ line = 1
  /\ table = [k \in Keys |-> None] /\ ever = [k \in Keys |-> {None}] /\ calls = [c \in Callers |-> Idle] /\ begun = 0
TraceNext == line <= Len(Runs[run]) /\ UNCHANGED run /\ Step(Line) /\ line' = line + 1
TraceSpec == TraceInit /\ [][TraceNext]_<<vars, run, line>>

\* How far TLC could follow each run. This needs a single worker.
ASSUME \A r \in DOMAIN Runs : TLCSet(r, 0)
Follow == IF line > TLCGet(run) THEN TLCSet(run, line) ELSE TRUE
EveryRunIsAllowed ==
  LET notAllowed == {r \in DOMAIN Runs : TLCGet(r) <= Len(Runs[r])}
  IN  \/ notAllowed = {}
      \/ /\ \A r \in notAllowed : PrintT("NOT ALLOWED: line " \o ToString(TLCGet(r)) \o " of run " \o ToString(r))
         /\ FALSE
=============================================================================
