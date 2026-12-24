---------------------------- MODULE TraceRetries ----------------------------
(* Whether what was done again is something that Retries.tla allows. RetryTraceTests.cs records runs of it. Each try,     *)
(* question and wait is a line and exactly one step of the specification. What it looks at before a try is not seen.      *)
EXTENDS Retries, Sequences, TLC
CONSTANTS Runs
VARIABLES run, line

Line == Runs[run][line]
Call(l) == calls[l.by]
(* A clock that is not the recorder's own can be a little behind *)
Behind == 5

Step(l) ==
  CASE l.kind = "Begin"  -> Begin(l.by, l.what, l.isCancelled)
    [] l.kind = "Cancel" -> Cancel(l.by)
    [] l.kind = "Tried"  -> Try(l.by, l.outcome, l.number, l.took)
    [] l.kind = "Asked"  -> l.number = Call(l).last /\ Ask(l.by, l.attempt, l.isAgain, l.wait)
    [] l.kind = "Waited" -> /\ Call(l).at = "waits"
                            /\ IF Call(l).kind = "mutate" THEN l.wait = Call(l).wait ELSE l.wait + Behind >= Call(l).wait
                            /\ Wait(l.by, l.next)
    [] l.kind = "Ended"  -> IF l.how = "cancelled" THEN StopWaiting(l.by) ELSE Call(l).at = l.how /\ Call(l).result = l.number /\ Return(l.by)
    [] l.kind = "Stopped" -> Return(l.by)

TraceInit == run \in DOMAIN Runs /\ line = 1 /\ Init
TraceNext ==
  \/ line <= Len(Runs[run]) /\ UNCHANGED run /\ Step(Line) /\ line' = line + 1
  \/ (\E c \in Callers : Look(c)) /\ UNCHANGED <<run, line>>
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
