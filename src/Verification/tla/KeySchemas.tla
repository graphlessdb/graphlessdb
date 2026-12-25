----------------------------- MODULE KeySchemas -----------------------------
(* What the keys of a table are is asked of DynamoDB once, and then remembered. TableSchemaService does this for calls    *)
(* made at once, and AmazonDynamoDBKeyService takes the key of an item with the answer.                                   *)
EXTENDS Naturals
CONSTANTS Callers, Tables, MaxFailures, Waits

(* Waits: whether only one call at a time asks *)
VARIABLES known, holder, calls, asked, failures
vars == <<known, holder, calls, asked, failures>>

Free == 0
Idle == [at |-> "idle"]
Init == known = {} /\ holder = Free /\ calls = [c \in Callers |-> Idle] /\ asked = [t \in Tables |-> 0] /\ failures = 0

Set(c, at) == calls' = [calls EXCEPT ![c] = [@ EXCEPT !.at = at]]
Call(c, t) ==
  /\ calls[c] = Idle /\ calls' = [calls EXCEPT ![c] = [at |-> "called", table |-> t]]
  /\ UNCHANGED <<known, holder, asked, failures>>
(* What is known is found without waiting. Otherwise it is looked for again after waiting. *)
Find(c) ==
  /\ calls[c].at = "called" /\ calls[c].table \in known /\ Set(c, "found")
  /\ UNCHANGED <<known, holder, asked, failures>>
Ask(c) ==
  /\ calls[c].at = "called" /\ calls[c].table \notin known /\ (Waits => holder = Free)
  /\ holder' = c /\ asked' = [asked EXCEPT ![calls[c].table] = @ + 1] /\ Set(c, "asking")
  /\ UNCHANGED <<known, failures>>
Answer(c) ==
  /\ calls[c].at = "asking" /\ holder' = Free /\ known' = known \cup {calls[c].table} /\ Set(c, "found")
  /\ UNCHANGED <<asked, failures>>
(* DynamoDB fails, or the call is cancelled, which it can also be while it waits. Another call then asks. *)
Fail(c) ==
  /\ calls[c].at \in {"called", "asking"} /\ failures < MaxFailures /\ failures' = failures + 1
  /\ holder' = (IF calls[c].at = "asking" THEN Free ELSE holder)
  /\ asked' = (IF calls[c].at = "asking" THEN [asked EXCEPT ![calls[c].table] = @ - 1] ELSE asked)
  /\ Set(c, "failed") /\ UNCHANGED known
Return(c) ==
  /\ calls[c].at \in {"found", "failed"} /\ calls' = [calls EXCEPT ![c] = Idle]
  /\ UNCHANGED <<known, holder, asked, failures>>

Next == \E c \in Callers : (\E t \in Tables : Call(c, t)) \/ Find(c) \/ Ask(c) \/ Answer(c) \/ Fail(c) \/ Return(c)
Spec == Init /\ [][Next]_vars /\ \A c \in Callers : WF_vars(Find(c)) /\ SF_vars(Ask(c)) /\ WF_vars(Answer(c)) /\ WF_vars(Return(c))

(* Apart from requests that failed *)
AskedOnce == \A t \in Tables : asked[t] <= 1
FoundIsKnown == \A c \in Callers : calls[c].at = "found" => calls[c].table \in known
CallsEnd == \A c \in Callers : (calls[c].at # "idle") ~> (calls[c].at = "idle")
=============================================================================
