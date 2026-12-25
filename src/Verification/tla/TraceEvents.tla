---------------------------- MODULE TraceEvents ----------------------------
(* Whether what the in-memory and file stores did with events is something that Events.tla allows. StoreTraceTests.cs     *)
(* records runs of them. Each line is exactly one step of the specification, apart from a call that is cancelled.         *)
EXTENDS Events, TLC
CONSTANT Runs
VARIABLES run, line

Line == Runs[run][line]

Step(l) ==
  CASE l.kind = "Put"       -> Put /\ written' = l.event
    [] l.kind = "Call"      -> Call(l.by)
    [] l.kind = "Dequeue"   -> Dequeue(l.by) /\ queue = l.batch
    [] l.kind = "Handle"    -> Handle(l.by) /\ Head(processor[l.by].batch) = l.event
    [] l.kind = "Fail"      -> Fail(l.by) /\ processor[l.by].batch = l.batch
    [] l.kind = "Return"    -> Return(l.by)
    [] l.kind = "Cancelled" -> processor[l.by] = Idle /\ UNCHANGED vars

TraceInit == Init /\ run \in DOMAIN Runs /\ line = 1
\* It is not known exactly when a call was cancelled, only that it was between its last line and when it told its caller
Cancels == \E p \in Line.leaving : Cancel(p) /\ UNCHANGED line
TraceNext ==
  /\ line <= Len(Runs[run]) /\ UNCHANGED run
  /\ (Step(Line) /\ line' = line + 1) \/ Cancels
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
