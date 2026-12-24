--------------------------- MODULE MCTransactions ---------------------------
(* The scenarios that TLC checks. Each .cfg file chooses one. *)
EXTENDS Transactions
CONSTANTS c1, c2, c3

SameItem == c1 :> <<{"a"}>> @@ c2 :> <<{"a"}>>
Opposite == c1 :> <<{"a"}, {"b"}>> @@ c2 :> <<{"b"}, {"a"}>>
LargeAndQuick == c1 :> <<{"a"}, {"b"}>> @@ c2 :> <<{"a", "b"}>>
Three == c1 :> <<{"a"}>> @@ c2 :> <<{"a"}>> @@ c3 :> <<{"a"}>>
Pairs == c1 :> <<{"a", "b"}>> @@ c2 :> <<{"a", "b"}>>
Alone == c1 :> <<{"a"}, {"b"}>>
=============================================================================
