----------------------------- MODULE StoreCalls -----------------------------
(* The requests that a call to a store makes, while other calls and processes write. A page is read until it is full.     *)
(* Items are read, and removed without a transaction, in batches, of which DynamoDB may do only a part. A transaction is  *)
(* one request, of which Transactions.tla has the detail. Clearing the table scans it and removes what was found, until   *)
(* nothing is found. The in-memory and file stores do all of a call in one step.                                          *)
(* It is of AmazonDynamoDBRDFTripleStore, AmazonDynamoDBRDFTripleIntegrityChecker, AmazonDynamoDBClientExtensions,        *)
(* InMemoryRDFTripleStore and FileBasedRDFTripleStore.                                                                    *)
EXTENDS Integers, Sequences, FiniteSets
CONSTANTS Keys, Values, Callers, Kinds, MaxChanges, MaxRetries, Design

(* Design: "Fixed", or what it was. "Lags": clearing reads what may be out of date. "Hurries": clearing scans again at    *)
(* once if DynamoDB did only a part, however often that happens.                                                          *)
VARIABLES table, ever, calls, changes
vars == <<table, ever, calls, changes>>

Missing == 0     \* No row
Placeholder == -1 \* A lock on an item that does not exist
Any == -2        \* Of a condition: whatever the item is, if there is one
Same == -3       \* Of a write: the item is only checked
Rows == Values \cup {Placeholder, Missing}
IsReal(value) == value \notin {Missing, Placeholder}
Idle == [at |-> "idle"]
ClearLimit == 25

Init ==
  /\ table \in [Keys -> Rows] /\ ever = [k \in Keys |-> {table[k], Missing}]
  /\ calls = [c \in Callers |-> Idle] /\ changes = 0

(* What each row has been is kept, as reads can lag, and what it has been during each call *)
SetTable(new) ==
  /\ table' = new /\ ever' = [k \in Keys |-> ever[k] \cup {new[k]}]
SetCall(c, call, new) ==
  calls' = [d \in Callers |->
    LET next == IF d = c THEN call ELSE calls[d] IN
    IF next.at = "idle" THEN next ELSE [next EXCEPT !.seen = [k \in Keys |-> @[k] \cup {new[k]}]]]
Goes(c, call) == SetCall(c, call, table) /\ UNCHANGED <<table, ever>>
Starts(c, call) == calls[c].at = "idle" /\ Goes(c, call) /\ UNCHANGED changes
Seen == [k \in Keys |-> {table[k]}]

(* Another process *)
Other(k, value) ==
  /\ changes < MaxChanges /\ changes' = changes + 1 /\ table[k] # value
  /\ LET new == [table EXCEPT ![k] = value] IN SetTable(new) /\ SetCall(0, Idle, new)

---------------------------------------------------------------------------
(* A page *)
BeginPage(c, wanted, start, limit, most, forward, consistent) ==
  Starts(c, [at |-> "reading", wanted |-> wanted, after |-> start, limit |-> limit, most |-> most,
             forward |-> forward, consistent |-> consistent, found |-> <<>>, begun |-> start, seen |-> Seen])

NoStart == 0
Before(call, a, b) == IF call.forward THEN a < b ELSE a > b
Rest(call) == {k \in call.wanted : call.after = NoStart \/ Before(call, call.after, k)}
(* One more than the limit shows whether there is another page *)
Smaller(a, b) == IF a < b THEN a ELSE b
Asked(call) == Smaller(call.limit + 1 - Len(call.found), call.most)

(* DynamoDB answers with items, which are in order. If it says that there may be more, they are only up to the last one.  *)
(* It can stop early, and say that there may be more when there are not. Reads that are not consistent can lag.           *)
Answers(call, items, more) ==
  LET rest == Rest(call)
      last == items[Len(items)][1]
      covered == IF more THEN {k \in rest : ~Before(call, last, k)} ELSE rest
      has == {items[i][1] : i \in DOMAIN items}
  IN  /\ more => items # <<>>
      /\ Len(items) <= Asked(call)
      /\ \A i, j \in DOMAIN items : i < j => Before(call, items[i][1], items[j][1])
      /\ has \subseteq covered
      /\ \A i \in DOMAIN items : items[i][2] # Missing
      /\ \A i \in DOMAIN items : items[i][2] \in (IF call.consistent THEN {table[items[i][1]]} ELSE ever[items[i][1]])
      /\ call.consistent => \A k \in covered \ has : table[k] = Missing

RealItems(items) == SelectSeq(items, LAMBDA item : IsReal(item[2]))
ReadPage(c, items, more) ==
  /\ calls[c].at = "reading" /\ Answers(calls[c], items, more)
  /\ LET found == calls[c].found \o RealItems(items)
         readOn == more /\ Len(found) <= calls[c].limit
     IN  Goes(c, [calls[c] EXCEPT !.found = found, !.after = IF more THEN items[Len(items)][1] ELSE @,
                                  !.at = IF readOn THEN "reading" ELSE "read"])
  /\ UNCHANGED changes

HasNext(call) == Len(call.found) > call.limit
Result(call) == SubSeq(call.found, 1, Smaller(Len(call.found), call.limit))

---------------------------------------------------------------------------
(* Batches. If inOrder, each is finished before the next begins, and otherwise they are all begun at once. *)
Batches(keys) == [i \in DOMAIN keys |-> [rest |-> keys[i], requests |-> 0]]
BeginBatches(c, kind, keys, inOrder, consistent) ==
  Starts(c, [at |-> "asking", kind |-> kind, keys |-> UNION {keys[i] : i \in DOMAIN keys}, batches |-> Batches(keys), inOrder |-> inOrder,
             consistent |-> consistent, got |-> [k \in Keys |-> Missing], seen |-> Seen, wasEmpty |-> FALSE])

IsDone(batch) == batch.rest = {}
GivesUp(batch) == ~IsDone(batch) /\ batch.requests > MaxRetries
IsOver(batches, inOrder) ==
  \/ \A i \in DOMAIN batches : IsDone(batches[i]) \/ GivesUp(batches[i])
  \/ inOrder /\ \E i \in DOMAIN batches : GivesUp(batches[i])

(* DynamoDB does some of what is left of a batch, or none if it is busy. Values are those read. *)
Ask(c, b, done, values) ==
  /\ calls[c].at = "asking" /\ b \in DOMAIN calls[c].batches
  /\ LET call == calls[c]
         batch == call.batches[b]
         left == [batch EXCEPT !.rest = @ \ done, !.requests = @ + 1]
         batches == [call.batches EXCEPT ![b] = left]
         over == IsOver(batches, call.inOrder)
         new == IF call.kind = "get" THEN table ELSE [k \in Keys |-> IF k \in done THEN Missing ELSE table[k]]
     IN  /\ ~IsDone(batch) /\ ~GivesUp(batch) /\ done \subseteq batch.rest
         /\ call.inOrder => \A i \in 1..b - 1 : IsDone(call.batches[i])
         /\ call.kind = "get" => \A k \in done : values[k] \in (IF call.consistent THEN {table[k]} ELSE ever[k])
         /\ SetTable(new)
         /\ SetCall(c, [call EXCEPT
              !.batches = batches,
              !.got = [k \in Keys |-> IF call.kind = "get" /\ k \in done THEN values[k] ELSE @[k]],
              !.at = CASE call.kind = "clear" /\ Design = "Hurries" -> "scanning"
                       [] ~over -> "asking"
                       [] \E i \in DOMAIN batches : ~IsDone(batches[i]) -> "gaveUp"
                       [] call.kind = "clear" -> "scanning"
                       [] OTHER -> "asked"], new)
  /\ UNCHANGED changes

(* What the caller is given does not have placeholders *)
Got(call, k) == IF IsReal(call.got[k]) THEN call.got[k] ELSE Missing

---------------------------------------------------------------------------
(* A transaction. Each change has the key, the value that the item must have, and its new one. *)
BeginWrite(c, writes) == Starts(c, [at |-> "writing", writes |-> writes, seen |-> Seen])
Holds(write) == IF write[2] = Any THEN IsReal(table[write[1]]) ELSE table[write[1]] = write[2]
Commit(c) ==
  /\ calls[c].at = "writing" /\ UNCHANGED changes
  /\ LET writes == calls[c].writes
         new == [k \in Keys |-> LET own == {w \in writes : w[1] = k /\ w[3] # Same} IN IF own = {} THEN table[k] ELSE (CHOOSE w \in own : TRUE)[3]]
     IN  IF \A w \in writes : Holds(w)
         THEN SetTable(new) /\ SetCall(c, [calls[c] EXCEPT !.at = "written"], new)
         ELSE Goes(c, [calls[c] EXCEPT !.at = "refused"])

---------------------------------------------------------------------------
(* Clearing the table *)
BeginClear(c) ==
  Starts(c, [at |-> "scanning", kind |-> "clear", batches |-> <<>>, inOrder |-> TRUE, consistent |-> Design # "Lags",
             got |-> [k \in Keys |-> Missing], keys |-> {}, seen |-> Seen, wasEmpty |-> FALSE])
Scan(c, found) ==
  /\ calls[c].at = "scanning" /\ Cardinality(found) <= ClearLimit
  /\ IF calls[c].consistent
     THEN (\A k \in found : table[k] # Missing) /\ (found = {} => \A k \in Keys : table[k] = Missing)
     ELSE \A k \in found : ever[k] # {Missing}
  /\ Goes(c, [calls[c] EXCEPT !.batches = Batches(<<found>>), !.at = IF found = {} THEN "cleared" ELSE "asking",
                              !.wasEmpty = @ \/ \A k \in Keys : table[k] = Missing])
  /\ UNCHANGED changes

---------------------------------------------------------------------------
Finished == {"read", "asked", "gaveUp", "written", "refused", "cleared"}
Return(c) == calls[c].at \in Finished /\ Goes(c, Idle) /\ UNCHANGED changes

(* What there is to check with a few keys *)
Partitions == {<<{1, 2}, {3}>>, <<{2}>>}
RECURSIVE InOrder(_, _)
InOrder(ks, forward) ==
  IF ks = {} THEN <<>>
  ELSE LET k == CHOOSE k \in ks : \A l \in ks : IF forward THEN k <= l ELSE k >= l IN <<k>> \o InOrder(ks \ {k}, forward)
Replies(call) ==
  UNION {LET ordered == InOrder(has, call.forward) IN
         {[i \in DOMAIN ordered |-> <<ordered[i], f[ordered[i]]>>] :
            f \in {f \in [has -> Rows] : \A k \in has : f[k] \in (IF call.consistent THEN {table[k]} ELSE ever[k])}} : has \in SUBSET Rest(call)}

Begin(c) ==
  \/ "page" \in Kinds /\ \E start \in {NoStart, 2}, limit \in 1..2, forward, consistent \in BOOLEAN : BeginPage(c, Keys, start, limit, 2, forward, consistent)
  \/ \E kind \in Kinds \cap {"get", "remove"}, keys \in Partitions, inOrder \in BOOLEAN : BeginBatches(c, kind, keys, inOrder, TRUE)
  \/ "write" \in Kinds /\ \E w \in {{<<1, Missing, 1>>, <<2, Any, 1>>}, {<<1, 1, Missing>>, <<3, Any, Same>>}} : BeginWrite(c, w)
  \/ "clear" \in Kinds /\ BeginClear(c)
Continue(c) ==
  \/ calls[c].at = "reading" /\ \E items \in Replies(calls[c]), more \in BOOLEAN : ReadPage(c, items, more)
  \/ calls[c].at = "asking" /\ \E b \in DOMAIN calls[c].batches : \E done \in SUBSET calls[c].batches[b].rest : Ask(c, b, done, table)
  \/ Commit(c)
  \/ \E found \in SUBSET Keys : Scan(c, found)
Next ==
  \/ \E k \in Keys, value \in Rows : Other(k, value)
  \/ \E c \in Callers : Begin(c) \/ Continue(c) \/ Return(c)
Spec == Init /\ [][Next]_vars /\ \A c \in Callers : WF_vars(Continue(c)) /\ WF_vars(Return(c))

---------------------------------------------------------------------------
Is(c, at) == calls[c].at = at
InResult(call, k) == \E i \in DOMAIN Result(call) : Result(call)[i][1] = k

(* Every item on a page was there during the call, or before it if the read can lag. They are in order, so none is twice. *)
PagesHaveOnlyItems == \A c \in Callers : Is(c, "read") => LET call == calls[c] IN
  /\ \A i \in DOMAIN Result(call) : LET item == Result(call)[i] IN
       /\ item[1] \in call.wanted /\ IsReal(item[2]) /\ item[2] \in (IF call.consistent THEN call.seen ELSE ever)[item[1]]
       /\ call.begun # NoStart => Before(call, call.begun, item[1])
  /\ \A i, j \in DOMAIN Result(call) : i < j => Before(call, Result(call)[i][1], Result(call)[j][1])
(* A page has every item up to its last one, or all of them if it says that there are no more, that was there throughout *)
PagesMissNothing == \A c \in Callers : Is(c, "read") => LET call == calls[c] IN
  /\ HasNext(call) => Len(Result(call)) = call.limit
  /\ call.consistent => \A k \in call.wanted :
       \/ InResult(call, k) \/ call.seen[k] \cap {Missing, Placeholder} # {}
       \/ call.begun # NoStart /\ ~Before(call, call.begun, k)
       \/ HasNext(call) /\ Before(call, Result(call)[call.limit][1], k)
GetsAreOfTheCall == \A c \in Callers : Is(c, "asked") /\ calls[c].kind = "get" /\ calls[c].consistent =>
  \A k \in calls[c].keys : calls[c].got[k] \in calls[c].seen[k]
RemovesAreDone == \A c \in Callers : Is(c, "asked") /\ calls[c].kind = "remove" => \A k \in calls[c].keys : Missing \in calls[c].seen[k]
WritesAreWhole == \A c \in Callers : Is(c, "written") => \A w \in calls[c].writes :
  w[3] # Same => w[3] \in calls[c].seen[w[1]]
(* There was a moment in the call when the table was empty *)
ClearedIsEmpty == \A c \in Callers : Is(c, "cleared") => calls[c].wasEmpty
(* However busy DynamoDB is, once other processes stop writing *)
CallsEnd == \A c \in Callers : (calls[c].at # "idle") ~> (calls[c].at = "idle")
=============================================================================
