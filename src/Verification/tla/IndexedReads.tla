---------------------------- MODULE IndexedReads ----------------------------
(* What a consistent query finds when it reads an index, which lags, and then the nodes. There is one node. Each of its   *)
(* versions has a value for a property, or is Gone if the node has been deleted. The index has a row for its type, with   *)
(* a copy of the node, and a row for its value. Every row reaches the index separately, in the order that it was written. *)
(* It is of RDFTripleGraphQueryService, whose GetConnectionBy... functions read a page like this.                         *)
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Values, Gone, MaxVersion, Kind, Rechecks

(* Kind: "type" lists all nodes, "value" those with one value, and "order" all of them in order of the value.             *)
(* Rechecks: whether the node is read from the table, and left out if the row that led to it is not one that it has now   *)
VARIABLES versions, rows, copy, pending, query
vars == <<versions, rows, copy, pending, query>>

Wanted == CHOOSE v \in Values : TRUE
Current == Len(versions)

Init ==
  /\ versions = <<Gone>> /\ rows = {} /\ copy = 0 /\ pending = <<>>
  /\ query = [at |-> "idle"]

Put(value) ==
  /\ Current < MaxVersion /\ value # versions[Current]
  /\ LET old == versions[Current] IN
     pending' = pending
       \o <<[op |-> "copy", version |-> IF value = Gone THEN 0 ELSE Current + 1]>>
       \o (IF old = Gone THEN <<>> ELSE <<[op |-> "remove", value |-> old]>>)
       \o (IF value = Gone THEN <<>> ELSE <<[op |-> "add", value |-> value]>>)
  /\ versions' = Append(versions, value)
  /\ UNCHANGED <<rows, copy, query>>

(* The rows of one put can arrive in any order, so either can be first *)
CatchUp(i) ==
  /\ i \in 1..Len(pending) /\ i <= 2
  /\ i = 2 => pending[1].op # pending[2].op /\ "copy" \notin {pending[1].op, pending[2].op} /\ pending[1].value # pending[2].value
  /\ LET change == pending[i] IN
       CASE change.op = "copy" -> copy' = change.version /\ UNCHANGED rows
         [] change.op = "add" -> rows' = rows \cup {change.value} /\ UNCHANGED copy
         [] change.op = "remove" -> rows' = rows \ {change.value} /\ UNCHANGED copy
  /\ pending' = SubSeq(pending, 1, i - 1) \o SubSeq(pending, i + 1, Len(pending))
  /\ UNCHANGED <<versions, query>>

Begin ==
  /\ query.at = "idle"
  /\ query' = [at |-> "begun", from |-> Current, isUpToDate |-> pending = <<>>]
  /\ UNCHANGED <<versions, rows, copy, pending>>

(* What is found is a set of rows, each with the version of the copy, if that is what is returned *)
ReadIndex ==
  /\ query.at = "begun"
  /\ query' = [at |-> "rows", from |-> query.from, isUpToDate |-> query.isUpToDate, copy |-> copy,
               rows |-> IF Kind = "value" THEN rows \cap {Wanted} ELSE rows]
  /\ UNCHANGED <<versions, rows, copy, pending>>

(* The version of the node returned for each of the rows *)
ReadNodes ==
  /\ query.at = "rows"
  /\ LET exists == versions[Current] # Gone
         found == CASE Kind = "type" -> IF query.copy = 0 THEN <<>> ELSE IF ~Rechecks THEN <<query.copy>> ELSE IF exists THEN <<Current>> ELSE <<>>
                    [] OTHER -> LET kept == {v \in query.rows : exists /\ (Rechecks => versions[Current] = v)}
                                IN [i \in 1..Cardinality(kept) |-> Current]
     IN query' = [at |-> "done", from |-> query.from, isUpToDate |-> query.isUpToDate, to |-> Current, found |-> found]
  /\ UNCHANGED <<versions, rows, copy, pending>>

Next == (\E v \in Values \cup {Gone} : Put(v)) \/ (\E i \in 1..2 : CatchUp(i)) \/ Begin \/ ReadIndex \/ ReadNodes
Spec == Init /\ [][Next]_vars

Done == query.at = "done"
(* What is returned was in the table at some time during the query, and not only before it *)
IsCurrent == Done => \A i \in DOMAIN query.found : query.found[i] \in query.from..query.to /\ versions[query.found[i]] # Gone
(* It has the value that was asked for *)
IsWhatWasAskedFor == Done /\ Kind = "value" => \A i \in DOMAIN query.found : versions[query.found[i]] = Wanted
NotTwice == Done => Len(query.found) <= 1
(* It is found, if the index had caught up and the node did not change meanwhile. If the index lags, it can be missed. *)
FoundOnceTheIndexHasCaughtUp ==
  Done /\ query.isUpToDate /\ query.from = query.to
       /\ versions[query.to] # Gone /\ (Kind = "value" => versions[query.to] = Wanted)
    => Len(query.found) = 1
=============================================================================
