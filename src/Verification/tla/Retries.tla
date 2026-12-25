------------------------------ MODULE Retries ------------------------------
(* Doing something again after it has failed, with a wait in between. Whoever asked can cancel it at any time.            *)
(* "mutate" is MutateAsync of GraphQueryExecutionService, and GraphDBExtensions which calls it. It tries again after some *)
(* errors, for as long as a minute, and waits longer each time on average. "retry" is Retry.cs, whose caller says after   *)
(* each error whether to try again and how long to wait.                                                                  *)
EXTENDS Integers
CONSTANTS
  Callers,
  FirstWait, MaxTime,  \* Of "mutate", in milliseconds
  Design
(* Design: "Fixed", or what must not be done. "RetriesAll": any error is tried again. "LooksOnce": how long it has taken  *)
(* is only looked at if nothing has failed.                                                                              *)
VARIABLE calls

Idle == [at |-> "idle"]
Init == calls = [c \in Callers |-> Idle]
Set(c, call) == calls' = [calls EXCEPT ![c] = call]

(* last is the error that was last, if any. Errors and values have numbers.                                               *)
Begin(c, kind, isCancelled) ==
  /\ calls[c].at = "idle"
  /\ Set(c, [at |-> IF kind = "mutate" THEN "looks" ELSE "tries", kind |-> kind, isCancelled |-> isCancelled, tries |-> 0, time |-> 0, wait |-> FirstWait, last |-> 0, result |-> 0])
Cancel(c) == calls[c].at # "idle" /\ Set(c, [calls[c] EXCEPT !.isCancelled = TRUE])
Ends(call, how, result) == [call EXCEPT !.at = how, !.result = result]

(* Before each try of "mutate". It throws the last error if it is cancelled after one. *)
Look(c) ==
  LET call == calls[c]
      isLate == call.time > MaxTime /\ (Design # "LooksOnce" \/ call.last = 0)
  IN  /\ call.at = "looks"
      /\ Set(c, IF call.isCancelled THEN (IF call.last # 0 THEN Ends(call, "error", call.last) ELSE Ends(call, "gaveUp", 0))
                ELSE IF isLate THEN Ends(call, "late", 0) ELSE [call EXCEPT !.at = "tries"])

(* outcome is "ok", "passing" for an error that could pass, or "other". It took some time. *)
Try(c, outcome, number, took) ==
  LET call == calls[c]
      tried == [call EXCEPT !.tries = @ + 1, !.time = @ + took]
  IN  /\ call.at = "tries"
      /\ Set(c, IF outcome = "ok" THEN Ends(tried, "value", number)
                ELSE IF call.kind = "retry" THEN [tried EXCEPT !.at = "asks", !.last = number]
                ELSE IF outcome = "passing" \/ Design = "RetriesAll" THEN [tried EXCEPT !.at = "waits", !.last = number]
                ELSE Ends(tried, "error", number))
(* The caller of "retry" is told how many times it has been tried again *)
Ask(c, attempt, isAgain, wait) ==
  LET call == calls[c] IN
  /\ call.at = "asks" /\ attempt = call.tries - 1
  /\ Set(c, IF isAgain THEN [call EXCEPT !.at = "waits", !.wait = wait] ELSE Ends(call, "error", call.last))
(* The next wait of "mutate" is from 0.75 to 1.75 times as long, and each is rounded down *)
CanFollow(wait, next) == 100 * next >= 75 * wait - 100 /\ 100 * next <= 175 * (wait + 1)
Wait(c, next) ==
  LET call == calls[c] IN
  /\ call.at = "waits" /\ (call.kind = "mutate" => CanFollow(call.wait, next))
  /\ Set(c, [call EXCEPT !.at = IF call.kind = "mutate" THEN "looks" ELSE "tries", !.time = @ + call.wait, !.wait = next])
(* A wait ends when it is cancelled, or does not begin *)
StopWaiting(c) == calls[c].at = "waits" /\ calls[c].isCancelled /\ Set(c, Ends(calls[c], "cancelled", 0))

IsOver(call) == call.at \in {"value", "error", "gaveUp", "late", "cancelled"}
Return(c) == IsOver(calls[c]) /\ Set(c, Idle)
=============================================================================
