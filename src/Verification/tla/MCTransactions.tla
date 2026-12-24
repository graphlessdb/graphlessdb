--------------------------- MODULE MCTransactions ---------------------------
(* The scenarios that TLC checks. Each .cfg file chooses one. *)
EXTENDS Transactions
CONSTANTS c1, c2, c3, r1

Updates == [c \in Clients |-> [r \in DOMAIN Batches[c] |-> [i \in {"a", "b"} |-> "Update"]]]
NoReads == <<>>

SameItem == c1 :> <<{"a"}>> @@ c2 :> <<{"a"}>>
Opposite == c1 :> <<{"a"}, {"b"}>> @@ c2 :> <<{"b"}, {"a"}>>
LargeAndQuick == c1 :> <<{"a"}, {"b"}>> @@ c2 :> <<{"a", "b"}>>
Three == c1 :> <<{"a"}>> @@ c2 :> <<{"a"}>> @@ c3 :> <<{"a"}>>
Pairs == c1 :> <<{"a", "b"}>> @@ c2 :> <<{"a", "b"}>>
Alone == c1 :> <<{"a"}, {"b"}>>

\* What the clients do, when it is not only to update
OnePair == c1 :> <<{"a", "b"}>> @@ c2 :> <<{"a"}>>
InOrder == c1 :> <<{"a"}, {"b"}>> @@ c2 :> <<{"a"}, {"b"}>>
\* The same in every request
InEach(ops) == [c \in Clients |-> [r \in DOMAIN Batches[c] |-> ops[c]]]
CreateThenDelete == InEach(c1 :> ("a" :> "Update") @@ c2 :> ("a" :> "Delete"))
PutAndDelete == InEach(c1 :> ("a" :> "Put" @@ "b" :> "Delete") @@ c2 :> ("a" :> "Delete"))
CheckAndPut == InEach(c1 :> ("a" :> "Check" @@ "b" :> "Put") @@ c2 :> ("a" :> "Put"))
GetsAndWrites == InEach(c1 :> [i \in {"a", "b"} |-> "Get"] @@ c2 :> ("a" :> "Update" @@ "b" :> "Delete"))
\* A transaction that reads what it has written, and one that writes what it has read
SameTwice == c1 :> <<{"a"}, {"a"}, {"a"}>> @@ c2 :> <<{"a"}>>
ReadsAndWrites == c1 :> <<[i \in {"a"} |-> "Get"], [i \in {"a"} |-> "Update"], [i \in {"a"} |-> "Get"]>> @@ c2 :> <<[i \in {"a"} |-> "Update"]>>
SameAndOther == c1 :> <<{"a"}, {"a", "b"}, {"a"}>> @@ c2 :> <<{"a"}>>
DeletesAndReads == c1 :> <<[i \in {"a"} |-> "Get"], "a" :> "Delete" @@ "b" :> "Check", [i \in {"a"} |-> "Get"]>> @@ c2 :> <<[i \in {"a"} |-> "Put"]>>
ReturnsBoth(t, r, i) == IF t = c1 /\ r = 2 THEN "New" ELSE IF t = c2 THEN "Old" ELSE "Nothing"

\* Each depends on the other not having written
OnlyFirst(t, r, i) == IF i = "a" THEN "Unwritten" ELSE "None"
\* The second creates what the first needs to exist, or to be missing
NeedsA(t, r, i) == IF t = c1 /\ i = "a" THEN "Exists" ELSE IF t = c2 THEN "Missing" ELSE "None"
CheckAndDelete == InEach(c1 :> ("a" :> "Check" @@ "b" :> "Delete") @@ c2 :> ("a" :> "Update"))
UnlessWritten(t, r, i) == "Unwritten"

\* The second client only commits the transaction of the first
OneOfTwo == c1 :> <<{"a"}, {"b"}>> @@ c2 :> <<>>
Resumed(c) == c1
UpdateThenDelete == c1 :> <<"a" :> "Update", "b" :> "Delete">> @@ c2 :> <<>>
GetThenGet == c1 :> <<"a" :> "Get", "b" :> "Get">> @@ c2 :> <<>>
ResumedAndOther == c1 :> <<{"a"}>> @@ c2 :> <<>> @@ c3 :> <<{"a"}>>
DeleteAndUpdate == c1 :> <<"a" :> "Delete">> @@ c2 :> <<>> @@ c3 :> <<"a" :> "Update">>
GetAndUpdate == c1 :> <<"a" :> "Get">> @@ c2 :> <<>> @@ c3 :> <<"a" :> "Update">>
FirstTwo(c) == IF c = c2 THEN c1 ELSE c
Everyone == Clients
Each(reader) == "Batch"
Uncommitted(reader) == "Uncommitted"
No == FALSE

ReadA == r1 :> {"a"}
ReadBoth == r1 :> {"a", "b"}
=============================================================================
