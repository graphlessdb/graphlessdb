------------------------------ MODULE Progress ------------------------------
(* Can clients that write to the same items keep making each other fail? A write
   that is too large for one DynamoDB transaction locks its items a batch at a time.
   A client that finds an item locked gives up all of its locks and tries again.

   This has only what matters to that. Transactions.tla has the detail. *)
EXTENDS Integers, Sequences, FiniteSets

CONSTANTS
  Clients,
  Crashed,   \* clients that stopped while holding locks
  Wants,     \* the items that each client writes, in the order the caller gave them
  None,
  Sorts      \* items are locked in the same order by everyone, as the C# does

VARIABLES
  holder,    \* who has locked each item
  got,       \* how many of its items each client has locked
  state      \* "locking", "releasing" or "done"

vars == <<holder, got, state>>
Range(s) == {s[n] : n \in DOMAIN s}
Items == UNION {Range(Wants[c]) : c \in Clients}

RECURSIVE Sorted(_)
Sorted(S) == IF S = {} THEN <<>>
             ELSE LET least == CHOOSE i \in S : \A j \in S : i <= j IN <<least>> \o Sorted(S \ {least})

Order(c) == IF Sorts THEN Sorted(Range(Wants[c])) ELSE Wants[c]
Next1(c) == Order(c)[got[c] + 1]
Without(c) == [i \in Items |-> IF holder[i] = c THEN None ELSE holder[i]]

Init ==
  /\ \E h \in [Items -> Crashed \cup {None}] : holder = h
  /\ got = [c \in Clients |-> 0]
  /\ state = [c \in Clients |-> "locking"]

Lock(c) ==
  /\ state[c] = "locking" /\ got[c] < Len(Order(c)) /\ holder[Next1(c)] = None
  /\ holder' = [holder EXCEPT ![Next1(c)] = c]
  /\ got' = [got EXCEPT ![c] = @ + 1]
  /\ UNCHANGED state

\* Someone else has the item
GiveUp(c) ==
  /\ state[c] = "locking" /\ got[c] < Len(Order(c)) /\ holder[Next1(c)] \in Clients
  /\ state' = [state EXCEPT ![c] = "releasing"]
  /\ UNCHANGED <<holder, got>>

\* Whoever had the item stopped long ago, so their transaction can be rolled back
RollBackOther(c) ==
  /\ state[c] = "locking" /\ got[c] < Len(Order(c)) /\ holder[Next1(c)] \in Crashed
  /\ holder' = Without(holder[Next1(c)])
  /\ UNCHANGED <<got, state>>

Release(c) ==
  /\ state[c] = "releasing"
  /\ holder' = Without(c)
  /\ got' = [got EXCEPT ![c] = 0]
  /\ state' = [state EXCEPT ![c] = "locking"]

Commit(c) ==
  /\ state[c] = "locking" /\ got[c] = Len(Order(c))
  /\ holder' = Without(c)
  /\ state' = [state EXCEPT ![c] = "done"]
  /\ UNCHANGED got

Step(c) == Lock(c) \/ GiveUp(c) \/ RollBackOther(c) \/ Release(c) \/ Commit(c)
Next == \E c \in Clients : Step(c)
Spec == Init /\ [][Next]_vars /\ \A c \in Clients : WF_vars(Step(c))

\* Every write is made in the end, if its caller keeps trying
EveryoneFinishes == \A c \in Clients : <>(state[c] = "done")
=============================================================================
