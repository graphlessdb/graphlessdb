----------------------------- MODULE ScopeCache -----------------------------
(* What a scope sees of one item, or of one query, through CachedRDFTripleStore when DynamoDB lags.                      *)
(* The values are numbered in the order that they are written. A read that is not consistent can return any of them.    *)
(* Several calls can be made at once in the scope, and other processes write to the store too.                          *)
(* Cache.dfy proves the same of the fixed design, for any number of calls.                                              *)
EXTENDS Naturals
CONSTANTS Threads, MaxValue, MaxCalls, Design, None

(* Design is one of                                                                                                     *)
(*   "Items":   as items were cached. A write removes the item, and a read that began before it is not remembered       *)
(*   "Queries": as queries were cached. Every response is remembered, and writes make no difference                     *)
(*   "Fixed":   once a scope has read or written something, it is only read again consistently. If something else       *)
(*              finished during a read, what is cached is forgotten                                                     *)
VARIABLES value, cached, token, seen, calls, thread, wrong
vars == <<value, cached, token, seen, calls, thread, wrong>>

Idle == [at |-> "idle"]
Max(a, b) == IF a > b THEN a ELSE b

Init ==
  /\ value = 0 /\ cached = None
  /\ token = 0                     \* changes whenever what is known about the item does
  /\ seen = 0                      \* the newest value that the scope has been told of, or that was there when it last wrote
  /\ calls = 0 /\ wrong = FALSE
  /\ thread = [t \in Threads |-> Idle]

OtherProcessWrites ==
  /\ value < MaxValue /\ value' = value + 1
  /\ UNCHANGED <<cached, token, seen, calls, thread, wrong>>

Begin(t, consistent) ==
  /\ thread[t] = Idle /\ calls < MaxCalls /\ calls' = calls + 1
  /\ IF ~consistent /\ cached # None
     THEN /\ wrong' = (wrong \/ cached < seen)
          /\ seen' = Max(seen, cached)
          /\ UNCHANGED thread
     ELSE /\ thread' = [thread EXCEPT ![t] = [at |-> "reading", token |-> token, floor |-> IF consistent THEN value ELSE seen,
                                              consistent |-> consistent \/ (Design = "Fixed" /\ token > 0)]]
          /\ UNCHANGED <<seen, wrong>>
  /\ UNCHANGED <<value, cached, token>>

Read(t) ==
  /\ thread[t].at = "reading"
  /\ \E v \in 0..value :
       /\ thread[t].consistent => v = value
       /\ thread' = [thread EXCEPT ![t] = [at |-> "read", token |-> thread[t].token, floor |-> thread[t].floor, v |-> v]]
  /\ UNCHANGED <<value, cached, token, seen, calls, wrong>>

Remember(t) ==
  /\ thread[t].at = "read"
  /\ LET v == thread[t].v
         isAlone == thread[t].token = token
     IN /\ wrong' = (wrong \/ v < thread[t].floor)
        /\ seen' = Max(seen, v)
        /\ CASE Design = "Queries" -> cached' = v /\ UNCHANGED token
             [] Design = "Items" -> cached' = (IF isAlone THEN v ELSE cached) /\ UNCHANGED token
             [] Design = "Fixed" ->
                  IF cached = v THEN UNCHANGED <<cached, token>>
                  ELSE cached' = (IF isAlone THEN v ELSE None) /\ token' = token + 1
  /\ thread' = [thread EXCEPT ![t] = Idle]
  /\ UNCHANGED <<value, calls>>

(* One that fails may or may not have been made *)
Write(t) ==
  /\ thread[t] = Idle /\ calls < MaxCalls /\ calls' = calls + 1
  /\ \/ value < MaxValue /\ value' = value + 1
     \/ UNCHANGED value
  /\ thread' = [thread EXCEPT ![t] = [at |-> "written"]]
  /\ UNCHANGED <<cached, token, seen, wrong>>

FinishWrite(t) ==
  /\ thread[t].at = "written"
  /\ seen' = value
  /\ IF Design = "Queries" THEN UNCHANGED <<cached, token>> ELSE cached' = None /\ token' = token + 1
  /\ thread' = [thread EXCEPT ![t] = Idle]
  /\ UNCHANGED <<value, calls, wrong>>

Next == OtherProcessWrites \/ \E t \in Threads :
  Begin(t, TRUE) \/ Begin(t, FALSE) \/ Read(t) \/ Remember(t) \/ Write(t) \/ FinishWrite(t)
Spec == Init /\ [][Next]_vars

(* A call never returns anything older than what the scope had seen, or written, before the call began *)
NeverGoesBack == ~wrong
=============================================================================
