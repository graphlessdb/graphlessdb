----------------------------- MODULE MCProgress -----------------------------
(* The scenarios that TLC checks. Each .cfg file chooses one. *)
EXTENDS Progress, TLC
CONSTANTS c1, c2, c3, c4

OppositeOrder == c1 :> <<1, 2>> @@ c2 :> <<2, 1>>
Circle == c1 :> <<1, 2, 3>> @@ c2 :> <<3, 1, 2>> @@ c3 :> <<2, 3, 1>>
Overlap == c1 :> <<1, 2>> @@ c2 :> <<3, 2>> @@ c3 :> <<3, 1, 4>>
=============================================================================
