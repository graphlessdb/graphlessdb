-------------------------- MODULE TraceStoreCalls --------------------------
(* Whether what the stores and the integrity checker did is something that StoreCalls.tla allows. StoreCallTraceTests.cs  *)
(* records runs of them. Each request to DynamoDB is a line, and exactly one step of the specification. The in-memory and *)
(* file stores make no requests, so for them only when a call begins and ends is known. It must then be possible that     *)
(* each did all of its work at one moment between the two.                                                                *)
EXTENDS StoreCalls, TLC
CONSTANTS
  Runs,
  InOneStep,  \* Whether it is of a store that makes no requests
  WritesBehind \* How many writes a read that is not consistent can be behind, in such a store
VARIABLES run, line, past

Line == Runs[run][line]
Call(l) == calls[l.by]
ToValues(items) == [k \in Keys |-> LET own == {i \in DOMAIN items : items[i][1] = k} IN IF own = {} THEN Missing ELSE items[CHOOSE i \in own : TRUE][2]]
ToSet(sequence) == {sequence[i] : i \in DOMAIN sequence}

Step(l) ==
  CASE l.kind = "Other"      -> Other(l.key, l.value)
    [] l.kind = "BeginPage"  -> BeginPage(l.by, l.wanted, l.start, l.limit, l.most, l.forward, l.consistent)
    [] l.kind = "Read"       ->
         /\ Call(l).at = "reading" /\ l.asked = Asked(Call(l)) /\ l.start = Call(l).after
         /\ l.wanted = Call(l).wanted /\ l.forward = Call(l).forward /\ l.consistent = Call(l).consistent
         /\ ReadPage(l.by, l.items, l.more)
    [] l.kind = "Page"       -> Call(l).at = "read" /\ l.items = Result(Call(l)) /\ l.more = HasNext(Call(l)) /\ Return(l.by)
    [] l.kind = "BeginBatches" -> BeginBatches(l.by, l.op, l.batches, l.inOrder, l.consistent)
    [] l.kind = "Ask"        ->
         /\ Call(l).at = "asking" /\ (l.op = "get") = (Call(l).kind = "get") /\ (l.op = "get" => l.consistent = Call(l).consistent)
         /\ \E b \in DOMAIN Call(l).batches : Call(l).batches[b].rest = l.keys /\ Ask(l.by, b, l.done, ToValues(l.items))
    [] l.kind = "Got"        -> Call(l).at = "asked" /\ Call(l).kind = "get" /\ (\A i \in DOMAIN l.items : l.items[i][2] = Got(Call(l), l.items[i][1]))
                                /\ {item[1] : item \in ToSet(l.items)} = Call(l).keys /\ Return(l.by)
    [] l.kind = "Removed"    -> Call(l).at = "asked" /\ Call(l).kind = "remove" /\ Return(l.by)
    [] l.kind = "GaveUp"     -> Call(l).at = "gaveUp" /\ Return(l.by)
    [] l.kind = "BeginWrite" -> BeginWrite(l.by, l.writes)
    [] l.kind = "Commit"     -> Call(l).at = "writing" /\ l.writes = Call(l).writes /\ Commit(l.by) /\ calls'[l.by].at = (IF l.ok THEN "written" ELSE "refused")
    [] l.kind = "Wrote"      -> Call(l).at = "written" /\ Return(l.by)
    [] l.kind = "Refused"    -> Call(l).at = "refused" /\ Return(l.by)
    [] l.kind = "BeginClear" -> BeginClear(l.by)
    [] l.kind = "Scan"       -> Call(l).at = "scanning" /\ l.consistent = Call(l).consistent /\ l.asked = ClearLimit /\ Scan(l.by, l.keys)
    [] l.kind = "Cleared"    -> Call(l).at = "cleared" /\ Return(l.by)

(* All of a call at once, of the table as it is, or as it was after one of the last writes if the read can lag *)
Tables(call) == IF call.consistent THEN {table} ELSE ToSet(past)
Whole(c) ==
  LET call == calls[c] IN
  \/ /\ call.at = "reading"
     /\ \E t \in Tables(call) :
          LET there == InOrder({k \in Rest(call) : t[k] # Missing}, call.forward)
              count == Smaller(Len(there), Asked(call))
          IN  ReadPage(c, [i \in 1..count |-> <<there[i], t[there[i]]>>], count < Len(there))
  \/ call.at = "asking" /\ \E t \in Tables(call) : Ask(c, 1, call.batches[1].rest, t)
  \/ Commit(c)
IsWritten(c) == calls[c].at \in {"asking", "writing"} /\ (calls'[c].at = "written" \/ (calls'[c].at = "asked" /\ calls[c].kind = "remove"))

TraceInit ==
  /\ run \in DOMAIN Runs /\ line = 1
  /\ table = [k \in Keys |-> Missing] /\ ever = [k \in Keys |-> {Missing}] /\ calls = [c \in Callers |-> Idle] /\ changes = 0
  /\ past = <<table>>
TraceNext ==
  /\ line <= Len(Runs[run]) /\ UNCHANGED run
  /\ \/ Step(Line) /\ line' = line + 1 /\ UNCHANGED past
     \/ /\ InOneStep /\ UNCHANGED line
        /\ \E c \in Callers : /\ Whole(c)
                              /\ past' = IF ~IsWritten(c) THEN past
                                         ELSE SubSeq(Append(past, table'), IF Len(past) > WritesBehind THEN 2 ELSE 1, Len(past) + 1)
TraceSpec == TraceInit /\ [][TraceNext]_<<vars, run, line, past>>

\* How far TLC could follow each run. This needs a single worker.
ASSUME \A r \in DOMAIN Runs : TLCSet(r, 0)
Follow == IF line > TLCGet(run) THEN TLCSet(run, line) ELSE TRUE
EveryRunIsAllowed ==
  LET notAllowed == {r \in DOMAIN Runs : TLCGet(r) <= Len(Runs[r])}
  IN  \/ notAllowed = {}
      \/ /\ \A r \in notAllowed : PrintT("NOT ALLOWED: line " \o ToString(TLCGet(r)) \o " of run " \o ToString(r))
         /\ FALSE
=============================================================================
