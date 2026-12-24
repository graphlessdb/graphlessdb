------------------------------- MODULE Events -------------------------------
(* The events of one node, in the in-memory and file stores. Any number of calls to ProcessInMemoryNodeEventsAsync take   *)
(* them from a queue and give them to the handler, which can fail. DynamoDB Streams gives the changes to an item to the    *)
(* handler one at a time and in order, trying again after a failure, so the stores should too.                            *)
EXTENDS Naturals, Sequences
CONSTANTS Processors, MaxEvents, MaxFailures, OneAtATime
VARIABLES written, queue, processor, handled, failures, holder
vars == <<written, queue, processor, handled, failures, holder>>

Free == 0
Idle == [at |-> "idle"]
Init ==
  /\ written = 0 /\ queue = <<>> /\ handled = <<>> /\ failures = 0 /\ holder = Free
  /\ processor = [p \in Processors |-> Idle]

Put ==
  /\ written < MaxEvents /\ written' = written + 1 /\ queue' = Append(queue, written + 1)
  /\ UNCHANGED <<processor, handled, failures, holder>>

(* The events up to upTo were there when the call was made *)
Call(p) ==
  /\ processor[p] = Idle
  /\ processor' = [processor EXCEPT ![p] = [at |-> "called", upTo |-> written]]
  /\ UNCHANGED <<written, queue, handled, failures, holder>>

Dequeue(p) ==
  /\ processor[p].at = "called"
  /\ OneAtATime => holder \in {Free, p}
  /\ IF queue = <<>>
     THEN /\ processor' = [processor EXCEPT ![p] = [at |-> "returned", upTo |-> @.upTo]]
          /\ holder' = Free
          /\ UNCHANGED queue
     ELSE /\ processor' = [processor EXCEPT ![p] = [at |-> "handling", upTo |-> @.upTo, batch |-> queue]]
          /\ holder' = (IF OneAtATime THEN p ELSE Free)
          /\ queue' = <<>>
  /\ UNCHANGED <<written, handled, failures>>

(* The handler finishes with one event *)
Handle(p) ==
  /\ processor[p].at = "handling"
  /\ handled' = Append(handled, Head(processor[p].batch))
  /\ processor' = [processor EXCEPT ![p] =
       IF Len(@.batch) = 1 THEN [at |-> "called", upTo |-> @.upTo] ELSE [@ EXCEPT !.batch = Tail(@)]]
  /\ UNCHANGED <<written, queue, failures, holder>>

(* The caller is told that it failed *)
Fail(p) ==
  /\ processor[p].at = "handling" /\ failures < MaxFailures /\ failures' = failures + 1
  /\ queue' = processor[p].batch \o queue
  /\ processor' = [processor EXCEPT ![p] = Idle]
  /\ holder' = Free
  /\ UNCHANGED <<written, handled>>

(* So is one that gives up while it has no events. It counts as a failure, so that not every call does. *)
Cancel(p) ==
  /\ processor[p].at = "called" /\ failures < MaxFailures /\ failures' = failures + 1
  /\ processor' = [processor EXCEPT ![p] = Idle]
  /\ holder' = (IF holder = p THEN Free ELSE holder)
  /\ UNCHANGED <<written, queue, handled>>

Return(p) ==
  /\ processor[p].at = "returned"
  /\ processor' = [processor EXCEPT ![p] = Idle]
  /\ UNCHANGED <<written, queue, handled, failures, holder>>

Next == Put \/ \E p \in Processors : Call(p) \/ Dequeue(p) \/ Handle(p) \/ Fail(p) \/ Cancel(p) \/ Return(p)
Spec == Init /\ [][Next]_vars /\ \A p \in Processors : WF_vars(Call(p) \/ Dequeue(p) \/ Handle(p) \/ Return(p)) 

InOrder == \A i \in DOMAIN handled : handled[i] = i
(* After a call that did not fail, the events that were there before it have been handled *)
HandledWhenItReturns == \A p \in Processors : processor[p].at = "returned" => processor[p].upTo <= Len(handled)
AllAreHandled == \A n \in 1..MaxEvents : (written >= n) ~> (Len(handled) >= n)
=============================================================================
