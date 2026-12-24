-------------------------- MODULE TraceQueryCalls --------------------------
(* Whether what queries did is something that QueryCalls.tla allows. QueryCallTraceTests.cs records runs of them. Each    *)
(* request to the graph, with its answer, is a line and exactly one step of the specification.                            *)
EXTENDS QueryCalls, TLC
CONSTANTS Runs
VARIABLES run, line

Line == Runs[run][line]
Call(l) == calls[l.by]
(* A page has cursors, and what is found otherwise does not *)
Found(l) ==
  LET call == Call(l) IN
  /\ call.at = "found"
  /\ CASE l.how = "any" -> l.isAny = (call.found # <<>>)
       [] l.how = "items" -> l.items = Map(call.found, LAMBDA i : <<i.key, i.val>>)
       [] l.how = "page" ->
            /\ l.items = Map(call.found, LAMBDA i : <<i.cur, i.key, i.val>>)
            /\ l.more = call.isMore /\ ~l.moreBefore
            /\ l.first = (IF call.found = <<>> THEN <<>> ELSE call.found[1].cur)
            /\ l.last = (IF call.found = <<>> THEN <<>> ELSE call.found[Len(call.found)].cur)

Step(l) ==
  CASE l.kind = "Begin"     -> Begin(l.by, l.query, l.size, l.after, l.forward, l.inner, l.filtered, l.consistent, l.isNeeded)
    [] l.kind = "Answer"    -> Answer(l.by, l.request, l.answer)
    [] l.kind = "Found"     -> Found(l) /\ Return(l.by)
    [] l.kind = "NotFound"  -> Call(l).at = "failed" /\ Return(l.by)
    [] l.kind = "BeginPass" -> BeginPassing(l.by, l.what)
    [] l.kind = "Sent"      -> Call(l).at = "passing" /\ Call(l).what = l.what /\ Pass(l.by, l.isOk)
    [] l.kind = "Passed"    -> Call(l).at = "passed" /\ Return(l.by)
    [] l.kind = "Refused"   -> Call(l).at = "refused" /\ Return(l.by)

TraceInit == run \in DOMAIN Runs /\ line = 1 /\ Init
TraceNext == line <= Len(Runs[run]) /\ UNCHANGED run /\ Step(Line) /\ line' = line + 1
TraceSpec == TraceInit /\ [][TraceNext]_<<calls, run, line>>

\* How far TLC could follow each run. This needs a single worker.
ASSUME \A r \in DOMAIN Runs : TLCSet(r, 0)
Follow == IF line > TLCGet(run) THEN TLCSet(run, line) ELSE TRUE
EveryRunIsAllowed ==
  LET notAllowed == {r \in DOMAIN Runs : TLCGet(r) <= Len(Runs[r])}
  IN  \/ notAllowed = {}
      \/ /\ \A r \in notAllowed : PrintT("NOT ALLOWED: line " \o ToString(TLCGet(r)) \o " of run " \o ToString(r))
         /\ FALSE
=============================================================================
