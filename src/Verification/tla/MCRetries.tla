----------------------------- MODULE MCRetries -----------------------------
(* What there is to check of Retries.tla, with a clock that goes on by a few milliseconds at a time *)
EXTENDS Retries, Sequences
CONSTANTS Took, NextWaits, MaxTries
VARIABLES outcomes  \* Of each caller's tries, the numbers of which are how many there have been

allVars == <<calls, outcomes>>
MCInit == Init /\ outcomes = [c \in Callers |-> <<>>]
CanAsk(call, isAgain) == isAgain => call.tries <= MaxTries
Tries(c) == \E outcome \in {"ok", "passing", "other"}, took \in Took :
  Try(c, outcome, calls[c].tries + 1, took) /\ outcomes' = [outcomes EXCEPT ![c] = <<outcome>> \o @]
Goes(c) ==
  \/ /\ \/ Look(c) \/ StopWaiting(c)
        \/ calls[c].at = "asks" /\ \E isAgain \in BOOLEAN : CanAsk(calls[c], isAgain) /\ Ask(c, calls[c].tries - 1, isAgain, 1)
        \/ calls[c].at = "waits" /\ \E next \in NextWaits : Wait(c, next)
     /\ UNCHANGED outcomes
  \/ Tries(c)
Ended(c) == Return(c) /\ outcomes' = [outcomes EXCEPT ![c] = <<>>]
MCNext == \E c \in Callers :
  \/ \E kind \in {"mutate", "retry"}, isCancelled \in BOOLEAN : Begin(c, kind, isCancelled) /\ UNCHANGED outcomes
  \/ calls[c].at # "idle" /\ ~calls[c].isCancelled /\ ~IsOver(calls[c]) /\ Cancel(c) /\ UNCHANGED outcomes
  \/ Goes(c) \/ Ended(c)
MCSpec == MCInit /\ [][MCNext]_allVars /\ \A c \in Callers : WF_allVars(Goes(c)) /\ WF_allVars(Ended(c))

(* A value is only from a try that worked, and nothing is tried after that *)
ValuesAreRight == \A c \in Callers : LET o == outcomes[c] IN
  /\ calls[c].at = "value" => o # <<>> /\ o[1] = "ok" /\ calls[c].result = Len(o)
  /\ \A i \in DOMAIN o : o[i] = "ok" => i = 1
(* The error is the last one. "mutate" throws the first that will not pass. *)
ErrorsAreRight == \A c \in Callers : LET o == outcomes[c] IN
  /\ calls[c].at = "error" => o # <<>> /\ o[1] # "ok" /\ calls[c].result = Len(o)
  /\ calls[c].at # "idle" /\ calls[c].kind = "mutate" => \A i \in DOMAIN o : o[i] = "other" => i = 1 /\ calls[c].at = "error"
(* Nothing is tried again too late *)
TriesAreInTime == \A c \in Callers : calls[c].at = "tries" /\ calls[c].kind = "mutate" => calls[c].time <= MaxTime
OnlyCancelledIfAsked == \A c \in Callers : calls[c].at \in {"cancelled", "gaveUp"} => calls[c].isCancelled
CallsEnd == \A c \in Callers : (calls[c].at # "idle") ~> (calls[c].at = "idle")
=============================================================================
