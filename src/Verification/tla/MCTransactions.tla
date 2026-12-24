--------------------------- MODULE MCTransactions ---------------------------
(* The scenarios that TLC checks. Each .cfg file chooses one. *)
EXTENDS Transactions
CONSTANTS c1, c2, c3, r1

Updates == [c \in Clients |-> [i \in {"a", "b"} |-> "Update"]]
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
CreateThenDelete == c1 :> [i \in {"a"} |-> "Update"] @@ c2 :> [i \in {"a"} |-> "Delete"]
PutAndDelete == c1 :> ("a" :> "Put" @@ "b" :> "Delete") @@ c2 :> ("a" :> "Delete")
CheckAndPut == c1 :> ("a" :> "Check" @@ "b" :> "Put") @@ c2 :> ("a" :> "Put")
GetsAndWrites == c1 :> [i \in {"a", "b"} |-> "Get"] @@ c2 :> ("a" :> "Update" @@ "b" :> "Delete")
ReadA == r1 :> {"a"}
ReadBoth == r1 :> {"a", "b"}
=============================================================================
