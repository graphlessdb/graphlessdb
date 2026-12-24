-------------------------- MODULE TraceScopeCache --------------------------
(* Whether what CachedRDFTripleStore did is something that ScopeCache.tla allows. StoreTraceTests.cs records runs of it.  *)
(* Each line is exactly one step of the specification, and says what the store then had and what was then cached.       *)
EXTENDS ScopeCache, Integers, Sequences, TLC
CONSTANT Runs
VARIABLES run, line

Line == Runs[run][line]

\* A caller can ask not to be given what is cached, which is only read consistently if the scope knows of anything newer
Asked(l) == l.asked = "consistent" \/ (l.asked = "fresh" /\ token > 0)

Step(l) ==
  CASE l.kind = "Other"  -> OtherProcessWrites
    \* What is cached is returned without a request, and only then
    [] l.kind = "Hit"    -> l.asked = "any" /\ Begin(l.by, FALSE) /\ UNCHANGED thread /\ cached = l.value
    [] l.kind = "Begin"  -> Begin(l.by, Asked(l)) /\ thread'[l.by] # Idle /\ thread'[l.by].consistent = l.consistent
    [] l.kind = "Read"   -> Read(l.by) /\ thread'[l.by].v = l.value
    [] l.kind = "Return" -> Remember(l.by) /\ thread[l.by].v = l.value
    [] l.kind = "Write"  -> Write(l.by)
    [] l.kind = "Finish" -> FinishWrite(l.by)

TraceInit == Init /\ run \in DOMAIN Runs /\ line = 1
TraceNext ==
  /\ line <= Len(Runs[run]) /\ line' = line + 1 /\ UNCHANGED run
  /\ Step(Line) /\ value' = Line.current /\ cached' = Line.cached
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
