-------------------------- MODULE TraceKeySchemas --------------------------
(* Whether what TableSchemaService and AmazonDynamoDBKeyService did is something that KeySchemas.tla allows.              *)
(* StoreCallTraceTests.cs records runs of them. That a call finds what is known, or gives up while it waits, is not       *)
(* recorded, but only what it then returns.                                                                               *)
EXTENDS KeySchemas, Sequences, TLC
CONSTANTS Runs, KeysOf
VARIABLES run, line

Line == Runs[run][line]

Step(l) ==
  CASE l.kind = "Call"   -> Call(l.by, l.table)
    [] l.kind = "Ask"    -> calls[l.by].at = "called" /\ calls[l.by].table = l.table /\ Ask(l.by)
    [] l.kind = "Answer" -> calls[l.by].at = "asking" /\ Answer(l.by)
    [] l.kind = "Fail"   -> calls[l.by].at = "asking" /\ Fail(l.by)
    [] l.kind = "Return" -> calls[l.by].at = "found" /\ l.keys = KeysOf[calls[l.by].table] /\ Return(l.by)
    [] l.kind = "Failed" -> calls[l.by].at = "failed" /\ Return(l.by)

TraceInit == Init /\ run \in DOMAIN Runs /\ line = 1
TraceNext ==
  /\ line <= Len(Runs[run]) /\ UNCHANGED run
  /\ \/ Step(Line) /\ line' = line + 1
     \/ \E c \in Callers : UNCHANGED line /\ (Find(c) \/ (calls[c].at = "called" /\ Fail(c)))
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
