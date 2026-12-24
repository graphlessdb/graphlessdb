------------------------- MODULE TraceTransactions -------------------------
(* Whether what the C# did is something that Transactions.tla allows. TraceTests.cs records runs of the library: every    *)
(* request that it made, what the database had after it, and what each caller was told or given. TLC then looks for a behaviour     *)
(* of the specification that does the same, for every run. utils/run-traces.sh does both.                                 *)
(*                                                                                                                        *)
(* Each request is one step of the process that made it, at a label where the specification makes a request of that kind. *)
(* A request that changes nothing can also be no step at all, because the C# makes some that the specification leaves out. *)
(* The specification cannot do anything that is not in the recording, apart from steps that make no request.              *)
EXTENDS Transactions
CONSTANTS Runs, Databases   \* the database is an index, because many are the same
VARIABLES run, line

Line == Runs[run][line]
DatabaseIs(d) == rows' = d.rows /\ txs' = d.txs /\ images' = d.images

StepOf(p) == Complete(p) \/ (p \in Clients /\ Client(p)) \/ (p \in Housekeepers /\ Housekeeper(p)) \/ (p \in Readers /\ Reader(p))

\* The labels that make each kind of request. After a condition fails, the C# reads the transaction to find out why.
Labels == [
  AddTransaction    |-> {"Begin"},
  UpdateTransaction |-> {"AddRequest", "Decide", "Finalise"},
  ReadTransaction   |-> {"AddRequest", "Acquire", "Resolve", "Check", "Decide", "Finalise", "LookUp"},
  RemoveTransaction |-> {"Look"},
  Scan              |-> {},
  ReadItems         |-> {"ReadItems", "ReadBackup", "Apply", "Read"},
  WriteItems        |-> {"Acquire", "Apply", "Revert", "ReleaseItems"},
  AddImage          |-> {"SaveBackup"},
  ReadImage         |-> {"ReadImages", "Fetch"},
  RemoveImage       |-> {"DeleteImages"}]

\* The transaction that it is finishing has none, as its version goes up with each and once more when it is decided
NoRequests(p) == seen[p].version = 2

\* Steps that make no request
IsSilent(p) ==
  \/ pc[p] \in {"Resolved", "Finished", "Committed", "Fail", "Failed", "Revert"}
  \/ pc[p] = "Begin" /\ p \in Quick
  \/ pc[p] = "Decide" /\ seen[p].state # "Active"
  \/ pc[p] = "ReadImages" /\ (Commits(seen[p].state) \/ NoRequests(p))
  \/ pc[p] = "ReadItems" /\ (unread[p] = {} \/ NoRequests(p))
  \/ pc[p] = "ReadBackup" /\ \A i \in Batches[p][batch[p]] : IsRead(Ops[p][i])
  \/ pc[p] = "SaveBackup" /\ DOMAIN toSave[p] = {}
  \* Nothing is done to delete an item until it is released, or to read one that does not exist
  \/ pc[p] = "Apply" /\ \A i \in Batches[p][batch[p]] : Ops[p][i] = "Delete" \/ (IsReading(p) /\ (rows[i].transient \/ rows[i].owner # p))
  \/ pc[p] = "LookUp" /\ asking[p] = {}
  \/ pc[p] = "Fetch" /\ fetching[p] = {}
  \/ pc[p] = "ReleaseItems" /\ DOMAIN view[p] = {}
  \/ pc[p] = "DeleteImages" /\ \A r \in DOMAIN images[tx[p]] : images[tx[p]][r] = None
  \/ pc[p] = "Resolve" /\ blockers[p] = {}
  \/ pc[p] = "Look"

Silent ==
  /\ IsSilent(Line.by) /\ StepOf(Line.by)
  /\ UNCHANGED <<rows, txs, images, cancels, lost, line>>

Request ==
  /\ Line.kind \in DOMAIN Labels
  /\ DatabaseIs(Databases[Line.database])
  /\ Line.kind \in {"AddTransaction", "UpdateTransaction", "RemoveTransaction"} /\ Line.response \in {"ok", "lost"} => txs' # txs
  \* A read changes nothing
  /\ Line.kind \in {"ReadTransaction", "Scan", "ReadItems", "ReadImage"} => UNCHANGED <<rows, txs, images>>
  /\ \/ UNCHANGED vars
     \/ /\ pc[Line.by] \in Labels[Line.kind]
        /\ StepOf(Line.by)
        /\ cancels' = cancels + (IF Line.response = "busy" THEN 1 ELSE 0)
        /\ lost' = lost + (IF Line.response = "lost" THEN 1 ELSE 0)

Crashed == Line.kind = "Crash" /\ Crash(Line.by)

\* The caller is told what the specification says
Returned ==
  /\ Line.kind = "Return" /\ pc[Line.by] = "Done" /\ UNCHANGED vars
  /\ IF Line.by \in Readers THEN answer[Line.by] = Line.answer /\ (Line.response = "threw" <=> Line.answer = None)
     ELSE outcome[Line.by] = Line.response /\ (Line.answer # None => got[Line.by] = Line.answer)

TraceInit == Init /\ run \in DOMAIN Runs /\ line = 1
TraceNext ==
  /\ line <= Len(Runs[run])
  /\ UNCHANGED run
  /\ Silent \/ ((Request \/ Crashed \/ Returned) /\ line' = line + 1)
TraceSpec == TraceInit /\ [][TraceNext]_<<vars, run, line>>

\* The tests choose when to cancel a request
AnyTime(p) == TRUE

\* How far TLC could follow each run. This needs a single worker.
ASSUME \A r \in DOMAIN Runs : TLCSet(r, 0)
Follow == IF line > TLCGet(run) THEN TLCSet(run, line) ELSE TRUE
EveryRunIsAllowed ==
  LET notAllowed == {r \in DOMAIN Runs : TLCGet(r) <= Len(Runs[r])}
  IN  \/ notAllowed = {}
      \/ /\ \A r \in notAllowed : PrintT("NOT ALLOWED: line " \o ToString(TLCGet(r)) \o " of run " \o ToString(r))
         /\ FALSE
=============================================================================
