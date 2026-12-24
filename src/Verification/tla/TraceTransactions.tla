------------------------- MODULE TraceTransactions -------------------------
(* Whether what the C# did is something that Transactions.tla allows. TraceTests.cs records runs of the library: every    *)
(* request that it made, what the database had after it, and what each caller was told or given. TLC then looks for a behaviour     *)
(* of the specification that does the same, for every run. utils/run-traces.sh does both.                                 *)
(*                                                                                                                        *)
(* Each request is one step of the process that made it, at a label where the specification makes a request of that kind. *)
(* One that changes nothing can also be no step at all, but only at such a label. IsExtra says why.                       *)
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
  ReadTransaction   |-> {"AddRequest", "Acquire", "Resolve", "Check", "Decide", "Finalise", "LookUp", "LostLock", "Again", "ReadAgain"},
  RemoveTransaction |-> {"Look"},
  Scan              |-> {"Look"},
  ReadItems         |-> {"ReadItems", "ReadBackup", "Apply", "Read"},
  WriteItems        |-> {"Acquire", "Apply", "Revert", "ReleaseItems"},
  AddImage          |-> {"SaveBackup"},
  ReadImage         |-> {"ReadImages", "Fetch"},
  RemoveImage       |-> {"DeleteImages"}]

\* The transaction that it is finishing has none
NoRequests(p) == Requests(seen[p]) = 0

\* Steps that make no request
IsSilent(p) ==
  \/ pc[p] \in {"Resolved", "Finished", "Committed", "Fail", "Failed", "Revert", "Again", "LastRead"}
  \/ pc[p] = "Begin" /\ p \in Quick
  \/ pc[p] = "Decide" /\ seen[p].state # "Active"
  \/ pc[p] = "ReadImages" /\ (Commits(seen[p].state) \/ NoRequests(p))
  \/ pc[p] = "ReadItems" /\ (unread[p] = {} \/ NoRequests(p))
  \/ pc[p] = "ReadBackup" /\ \A i \in Batches[Of(p)][batch[p]] : IsRead(Ops[Of(p)][batch[p]][i])
  \/ pc[p] = "SaveBackup" /\ DOMAIN toSave[p] = {}
  \* Nothing is done to delete an item until it is released, or to read one that does not exist
  \/ pc[p] = "Apply" /\ Sending(Of(p), batch[p], held[p]) = {} /\ Reading(Of(p), batch[p], Requests(known[p]), held[p]) = {}
  \* Committing another's transaction starts by reading it
  \/ pc[p] = "Begin" /\ Of(p) # p
  \/ pc[p] = "LookUp" /\ asking[p] = {}
  \/ pc[p] = "Fetch" /\ fetching[p] = {}
  \/ pc[p] = "ReleaseItems" /\ DOMAIN view[p] = {}
  \/ pc[p] = "DeleteImages" /\ \A r \in DOMAIN images[tx[p]] : images[tx[p]][r] = None
  \/ pc[p] = "Resolve" /\ blockers[p] = {}
  \/ pc[p] = "Look"

Silent ==
  /\ IsSilent(Line.by) /\ StepOf(Line.by)
  /\ UNCHANGED <<rows, txs, images, cancels, lost, line>>
  /\ pc[Line.by] = "Again" => known[Line.by] # None /\ known' = known

\* What a reader has just read
Added(r) == {i \in left[r] : i \in DOMAIN saw'[r] /\ i \notin left'[r]}

\* A request that changes nothing need not be a step, because the C# makes several where the specification makes one, and some, such as
\* to delete a backup that was never made, where it makes none. But it has to be one that is made at this point.
IsExtra ==
  \/ pc[Line.by] \in Labels[Line.kind]
  \/ Line.kind = "ReadTransaction" /\ pc[Line.by] = "Look"
  \/ Line.kind = "ReadImage" /\ pc[Line.by] \in {"SaveBackup", "Revert"}
  \* It was sent before the crash
  \/ Line.by \in Clients /\ pc[Line.by] = "Done" /\ outcome[Line.by] = None

\* For each run, the lines of whoever was told that an item was busy by its request before. They are found once, because it is slow.
AfterBusy ==
  LET all == Runs
      Before(lines, l) == {k \in 1..(l - 1) : lines[k].by = lines[l].by}
      Busy(lines, l) == LET earlier == Before(lines, l) IN
        earlier # {} /\ LET last == lines[CHOOSE k \in earlier : \A other \in earlier : other <= k]
                       IN  last.kind = "WriteItems" /\ last.response = "busy"
  IN  TLCEval([r \in DOMAIN all |-> LET lines == all[r] IN
        {l \in DOMAIN lines : lines[l].kind = "WriteItems" /\ lines[l].response = "failed" /\ Busy(lines, l)}])

\* If a request to lock items is refused because one is busy, the C# has not found out whether they exist. So its second attempt can fail
\* because it guessed wrong, and then it gives up because of both.
GuessedAfterBusy == pc[Line.by] = "Acquire" /\ Line.by \notin Quick /\ line \in AfterBusy[run]

\* If items were locked or released, and nothing changed, then they already were
WasDone ==
  Line.kind = "WriteItems" /\ Line.response = "ok" =>
    /\ pc[Line.by] = "Acquire" => \A i \in Line.items : rows[i].owner = Of(Line.by)
    /\ pc[Line.by] = "ReleaseItems" => \A i \in Line.items : rows[i].owner # tx[Line.by]

Request ==
  /\ Line.kind \in DOMAIN Labels
  /\ DatabaseIs(Databases[Line.database])
  /\ Line.kind \in {"AddTransaction", "UpdateTransaction", "RemoveTransaction"} /\ Line.response \in {"ok", "lost"} => txs' # txs
  \* A read changes nothing, and nor does a request that DynamoDB refuses
  /\ Line.kind \in {"ReadTransaction", "Scan", "ReadItems", "ReadImage"} \/ Line.response \in {"busy", "failed"} => UNCHANGED <<rows, txs, images>>
  /\ \/ UNCHANGED vars /\ IsExtra /\ WasDone
     \/ /\ pc[Line.by] \in Labels[Line.kind]
        /\ StepOf(Line.by)
        \* DynamoDB reads the items of a batch one at a time, and can skip some, for the caller to ask for again
        /\ pc[Line.by] = "Read" =>
             CASE Line.response = "ok" -> Line.items \subseteq left[Line.by] /\ Line.items = Added(Line.by)
               [] Line.response = "skipped" -> Line.items \subseteq left[Line.by] /\ Added(Line.by) = {} /\ left'[Line.by] \cap Line.items = {}
               [] OTHER -> TRUE
        \* So that TLC does not try every way to divide the items between requests
        /\ pc[Line.by] = "ReadItems" /\ Line.response = "ok" => Line.items \cap unread[Line.by] # {} /\ unread'[Line.by] = unread[Line.by] \ Line.items
        /\ pc[Line.by] = "ReleaseItems" /\ Line.response \in {"ok", "failed"} => Line.items \subseteq DOMAIN view[Line.by] \ DOMAIN view'[Line.by]
        /\ pc[Line.by] = "Acquire" /\ Line.response = "ok" /\ Line.by \notin Quick => locking'[Line.by] \cap Line.items = {}
        /\ \/ cancels' = cancels + (IF Line.response = "busy" THEN 1 ELSE 0)
           \/ GuessedAfterBusy /\ cancels' = cancels + 1
        /\ lost' = lost + (IF Line.response = "lost" THEN 1 ELSE 0)

Crashed == Line.kind = "Crash" /\ Crash(Line.by)

\* The caller is told what the specification says. If a condition failed, then it is given the items that it failed for.
Returned ==
  /\ Line.kind = "Return" /\ Line.response # "answered" /\ pc[Line.by] = "Done" /\ UNCHANGED vars
  /\ IF Line.by \in Readers THEN answer[Line.by] = Line.answer /\ (Line.response = "threw" <=> Line.answer = None)
     ELSE /\ outcome[Line.by] = Line.response
          /\ Line.answer # None =>
               IF Line.response = "refused" THEN \E r \in DOMAIN got[Line.by] : got[Line.by] = (r :> Line.answer) ELSE got[Line.by] = Line.answer

\* A request of a transaction gave its answer, whether or not the transaction then commits. These are all of them so far.
Answered == Line.kind = "Return" /\ Line.response = "answered" /\ got[Line.by] = Line.answer /\ UNCHANGED vars

TraceInit == Init /\ run \in DOMAIN Runs /\ line = 1
TraceNext ==
  /\ line <= Len(Runs[run])
  /\ UNCHANGED run
  /\ Silent \/ ((Request \/ Crashed \/ Returned \/ Answered) /\ line' = line + 1)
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
