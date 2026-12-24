---------------------------- MODULE Transactions ----------------------------
(* Clients writing to the same items at once, as AmazonDynamoDBWithTransactions
   does it, with housekeeping, crashes and requests that DynamoDB cancels because
   the items are busy. Each label is one request to DynamoDB, in the order in which
   the C# makes them, so TLC searches every way in which they can interleave.

   Transactions.dfy proves that a design like this is all or nothing for any number
   of transactions. This adds what that leaves out: what each caller is told, and
   whether every call ends.

   An item's value is the set of transactions that have written to it. *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
  Clients,         \* each makes one call to TransactWriteItemsAsync
  Batches,         \* the items that each client writes, in batches
  Quick,           \* the clients whose write is small enough to need no locks
  Housekeepers,
  MaxCancels,      \* how many requests DynamoDB cancels because items are busy
  MaxLost,         \* how many times the response to a commit or rollback is lost
  MaxCrashes,
  None,
  \* The design. All are TRUE in the C#.
  ReportsCommit,   \* a call that finds its transaction committed says it succeeded
  CleansUpLater    \* once the outcome is decided, failing to clean up is not an error

ASSUME Quick \subseteq Clients

Range(s) == {s[n] : n \in DOMAIN s}
ItemsOf(t) == UNION Range(Batches[t])
Items == UNION {ItemsOf(t) : t \in Clients}
Free == [val |-> {}, owner |-> None, applied |-> FALSE]
Commits(state) == state \in {"Committing", "Committed"}
Final(state) == state \in {"Committed", "RolledBack"}

(* --algorithm Transactions
variables
  rows = [i \in Items |-> Free],
  txs = [t \in Clients |-> None],                                  \* None if there is no row
  images = [t \in Clients |-> [r \in DOMAIN Batches[t] |-> None]],
  cancels = 0,
  result = [p \in Clients \cup Housekeepers |-> None],              \* how the latest call ended
  \* These are not in the C#. They record what happened.
  decided = {},                                                    \* transactions that have committed
  outcome = [c \in Clients |-> None],                              \* what the caller was told
  crashes = 0,
  lost = 0;

define
  Exists(t) == txs[t] # None
  \* DynamoDB only cancels a request for being busy if something else is running
  MayCancel(p) == cancels < MaxCancels /\ \E q \in (Clients \cup Housekeepers) \ {p} : pc[q] \notin {"Done", "Look"}
  Image(t, i) ==
    LET saved == {r \in DOMAIN Batches[t] : images[t][r] # None /\ i \in DOMAIN images[t][r]}
    IN IF saved = {} THEN None ELSE images[t][CHOOSE r \in saved : TRUE][i]
  \* The result of asking for an outcome when the transaction has this state
  Result(state, rollback) ==
    IF Commits(state) = ~rollback THEN "ok" ELSE IF rollback THEN "committed" ELSE "rolledback"
end define;

\* CompleteTransactionAsync. `seen` is the transaction as it was last read.
procedure Complete(tx = None, rollback = FALSE, seen = None)
variables view = <<>>, backup = <<>>;
begin
Decide:
  if seen.state = "Active" then
    if ~Exists(tx) then
      result[self] := "notfound";
      return;
    elsif txs[tx].version = seen.version then
      if ~rollback then decided := decided \cup {tx}; end if;
      txs[tx] := [seen EXCEPT !.version = @ + 1, !.state = IF rollback THEN "RollingBack" ELSE "Committing"];
      either
        seen := [seen EXCEPT !.version = @ + 1, !.state = IF rollback THEN "RollingBack" ELSE "Committing"];
      or
        await lost < MaxLost;
        lost := lost + 1;
        result[self] := "cancelled";
        return;
      end either;
    elsif txs[tx].state = "Active" then
      seen := txs[tx];
      goto Decide;
    else
      result[self] := Result(txs[tx].state, rollback);
      return;
    end if;
  elsif Final(seen.state) then
    result[self] := Result(seen.state, rollback);
    return;
  end if;
ReadImages:
  backup := [i \in ItemsOf(tx) |-> Image(tx, i)];
ReadItems:
  either
    await MayCancel(self);
    cancels := cancels + 1;
    result[self] := IF CleansUpLater THEN Result(seen.state, rollback) ELSE "cancelled";
    return;
  or
    view := [i \in ItemsOf(tx) |-> rows[i]];
  end either;
ReleaseItems:
  either
    await MayCancel(self) /\ \E i \in ItemsOf(tx) : view[i].owner = tx;
    cancels := cancels + 1;
    result[self] := IF CleansUpLater THEN Result(seen.state, rollback) ELSE "cancelled";
    return;
  or
    if \A i \in ItemsOf(tx) : view[i].owner = tx => rows[i] = view[i] then
      rows := [i \in Items |->
        IF i \notin ItemsOf(tx) \/ view[i].owner # tx THEN rows[i]
        ELSE [Free EXCEPT !.val = IF Commits(seen.state) \/ ~rows[i].applied THEN rows[i].val ELSE backup[i]]];
    else
      goto ReadItems; \* another process changed an item first
    end if;
  end either;
DeleteImages:
  images[tx] := [r \in DOMAIN Batches[tx] |-> None];
Finalise:
  if ~Exists(tx) then
    result[self] := IF CleansUpLater THEN Result(seen.state, rollback) ELSE "notfound";
  else
    if txs[tx].version = seen.version then
      txs[tx] := [seen EXCEPT !.version = @ + 1, !.state = IF Commits(@) THEN "Committed" ELSE "RolledBack"];
    end if;
    result[self] := Result(seen.state, rollback);
  end if;
  return;
end procedure;

\* TransactWriteItemsAsync
fair process Client \in Clients
variables
  latest = None, batch = 1, retried = FALSE, blockers = {}, toSave = <<>>;
begin
Begin:
  if self \in Quick then
    goto Acquire;
  else
    txs[self] := [state |-> "Active", version |-> 1];
    latest := txs[self];
  end if;
AddRequest:
  if ~Exists(self) then
    result[self] := "notfound";
    goto Fail;
  elsif txs[self].version = latest.version then
    txs[self] := [latest EXCEPT !.version = @ + 1];
    latest := txs[self];
    retried := FALSE;
  else
    latest := txs[self];
    result[self] := Result(latest.state, FALSE);
    goto Fail;
  end if;
Acquire:
  either
    await MayCancel(self);
    cancels := cancels + 1;
    result[self] := "conflicted";
    goto Fail;
  or
    if self \notin Quick /\ (~Exists(self) \/ txs[self].state # "Active") then
      result[self] := IF Exists(self) THEN "rolledback" ELSE "notfound";
      goto Fail;
    elsif \A i \in Batches[self][batch] : rows[i].owner \in {None, self} then
      if self \in Quick then
        rows := [i \in Items |-> IF i \in Batches[self][batch] THEN [rows[i] EXCEPT !.val = @ \cup {self}] ELSE rows[i]];
        decided := decided \cup {self};
        outcome[self] := "ok";
        goto Done;
      else
        rows := [i \in Items |-> IF i \in Batches[self][batch] THEN [rows[i] EXCEPT !.owner = self] ELSE rows[i]];
        goto ReadBackup;
      end if;
    elsif retried then
      result[self] := "conflicted";
      goto Fail;
    else
      retried := TRUE;
      blockers := {rows[i].owner : i \in Batches[self][batch]} \ {None, self};
    end if;
  end either;
\* ProcessTransactionConflictAsync
Resolve:
  while blockers # {} do
    with b \in blockers do
      blockers := blockers \ {b};
      if ~Exists(b) then
        result[self] := "cancelled"; \* it released its items before its row was removed
        goto Fail;
      else
        either skip; \* it was updated recently, so leave it alone
        or call Complete(b, txs[b].state # "Committing", txs[b]);
        end either;
      end if;
    end with;
  Resolved:
    if result[self] = "cancelled" then goto Fail; else result[self] := None; end if;
  end while;
  goto Acquire;
ReadBackup:
  toSave := [i \in {j \in Batches[self][batch] : rows[j].owner = self} |-> rows[i].val];
SaveBackup:
  if DOMAIN toSave # {} /\ images[self][batch] = None then images[self][batch] := toSave; end if;
Check:
  if ~Exists(self) then
    result[self] := "notfound";
    goto Revert;
  else
    latest := txs[self];
    if latest.state # "Active" then
      call Complete(self, ~Commits(latest.state), latest);
      goto Finished;
    else
      goto Apply;
    end if;
  end if;
Finished:
  if result[self] = "cancelled" then goto Fail; else result[self] := "rolledback"; end if;
Revert:
  if \A i \in Batches[self][batch] : rows[i].owner = self /\ ~rows[i].applied then
    rows := [i \in Items |-> IF i \in Batches[self][batch] THEN [rows[i] EXCEPT !.owner = None] ELSE rows[i]];
  end if;
  goto Fail;
Apply:
  either
    await MayCancel(self);
    cancels := cancels + 1;
    result[self] := "cancelled";
    goto Fail;
  or
    if \A i \in Batches[self][batch] : rows[i].owner = self /\ ~rows[i].applied then
      rows := [i \in Items |->
        IF i \in Batches[self][batch] THEN [rows[i] EXCEPT !.val = @ \cup {self}, !.applied = TRUE] ELSE rows[i]];
      toSave := <<>>;
      if batch < Len(Batches[self]) then
        batch := batch + 1;
        goto AddRequest;
      else
        call Complete(self, FALSE, latest);
        goto Committed;
      end if;
    else
      result[self] := "cancelled";
      goto Fail;
    end if;
  end either;
Committed:
  if result[self] = "ok" then
    outcome[self] := "ok";
    goto Done;
  else
    skip; \* latest is not read again, so may be out of date
  end if;
Fail:
  if self \in Quick then
    outcome[self] := "threw";
    goto Done;
  else
    call Complete(self, TRUE, latest);
  end if;
Failed:
  outcome[self] := IF result[self] = "committed" /\ ReportsCommit THEN "ok" ELSE "threw";
end process;

\* RunHouseKeepingAsync. How old a transaction has to be is not modelled, so any may be chosen.
fair process Housekeeper \in Housekeepers
begin
Look:
  while TRUE do
    with x \in {y \in Clients : Exists(y)} do
      if Final(txs[x].state) then
        txs[x] := None;
      else
        call Complete(x, txs[x].state # "Committing", txs[x]);
      end if;
    end with;
  end while;
end process;
end algorithm; *)
\* BEGIN TRANSLATION
VARIABLES pc, rows, txs, images, cancels, result, decided, outcome, crashes, 
          lost, stack

(* define statement *)
Exists(t) == txs[t] # None

MayCancel(p) == cancels < MaxCancels /\ \E q \in (Clients \cup Housekeepers) \ {p} : pc[q] \notin {"Done", "Look"}
Image(t, i) ==
  LET saved == {r \in DOMAIN Batches[t] : images[t][r] # None /\ i \in DOMAIN images[t][r]}
  IN IF saved = {} THEN None ELSE images[t][CHOOSE r \in saved : TRUE][i]

Result(state, rollback) ==
  IF Commits(state) = ~rollback THEN "ok" ELSE IF rollback THEN "committed" ELSE "rolledback"

VARIABLES tx, rollback, seen, view, backup, latest, batch, retried, blockers, 
          toSave

vars == << pc, rows, txs, images, cancels, result, decided, outcome, crashes, 
           lost, stack, tx, rollback, seen, view, backup, latest, batch, 
           retried, blockers, toSave >>

ProcSet == (Clients) \cup (Housekeepers)

Init == (* Global variables *)
        /\ rows = [i \in Items |-> Free]
        /\ txs = [t \in Clients |-> None]
        /\ images = [t \in Clients |-> [r \in DOMAIN Batches[t] |-> None]]
        /\ cancels = 0
        /\ result = [p \in Clients \cup Housekeepers |-> None]
        /\ decided = {}
        /\ outcome = [c \in Clients |-> None]
        /\ crashes = 0
        /\ lost = 0
        (* Procedure Complete *)
        /\ tx = [ self \in ProcSet |-> None]
        /\ rollback = [ self \in ProcSet |-> FALSE]
        /\ seen = [ self \in ProcSet |-> None]
        /\ view = [ self \in ProcSet |-> <<>>]
        /\ backup = [ self \in ProcSet |-> <<>>]
        (* Process Client *)
        /\ latest = [self \in Clients |-> None]
        /\ batch = [self \in Clients |-> 1]
        /\ retried = [self \in Clients |-> FALSE]
        /\ blockers = [self \in Clients |-> {}]
        /\ toSave = [self \in Clients |-> <<>>]
        /\ stack = [self \in ProcSet |-> << >>]
        /\ pc = [self \in ProcSet |-> CASE self \in Clients -> "Begin"
                                        [] self \in Housekeepers -> "Look"]

Decide(self) == /\ pc[self] = "Decide"
                /\ IF seen[self].state = "Active"
                      THEN /\ IF ~Exists(tx[self])
                                 THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                                      /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                      /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                      /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                      /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                      /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                      /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                      /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                      /\ UNCHANGED << txs, decided, lost >>
                                 ELSE /\ IF txs[tx[self]].version = seen[self].version
                                            THEN /\ IF ~rollback[self]
                                                       THEN /\ decided' = (decided \cup {tx[self]})
                                                       ELSE /\ TRUE
                                                            /\ UNCHANGED decided
                                                 /\ txs' = [txs EXCEPT ![tx[self]] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF rollback[self] THEN "RollingBack" ELSE "Committing"]]
                                                 /\ \/ /\ seen' = [seen EXCEPT ![self] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF rollback[self] THEN "RollingBack" ELSE "Committing"]]
                                                       /\ pc' = [pc EXCEPT ![self] = "ReadImages"]
                                                       /\ UNCHANGED <<result, lost, stack, tx, rollback, view, backup>>
                                                    \/ /\ lost < MaxLost
                                                       /\ lost' = lost + 1
                                                       /\ result' = [result EXCEPT ![self] = "cancelled"]
                                                       /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                                       /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                                       /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                                       /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                                       /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                                       /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                                       /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                            ELSE /\ IF txs[tx[self]].state = "Active"
                                                       THEN /\ seen' = [seen EXCEPT ![self] = txs[tx[self]]]
                                                            /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                                            /\ UNCHANGED << result, 
                                                                            stack, 
                                                                            tx, 
                                                                            rollback, 
                                                                            view, 
                                                                            backup >>
                                                       ELSE /\ result' = [result EXCEPT ![self] = Result(txs[tx[self]].state, rollback[self])]
                                                            /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                                            /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                                            /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                                            /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                                            /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                                            /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                                            /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                                 /\ UNCHANGED << txs, decided, 
                                                                 lost >>
                      ELSE /\ IF Final(seen[self].state)
                                 THEN /\ result' = [result EXCEPT ![self] = Result(seen[self].state, rollback[self])]
                                      /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                      /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                      /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                      /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                      /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                      /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                      /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                 ELSE /\ pc' = [pc EXCEPT ![self] = "ReadImages"]
                                      /\ UNCHANGED << result, stack, tx, 
                                                      rollback, seen, view, 
                                                      backup >>
                           /\ UNCHANGED << txs, decided, lost >>
                /\ UNCHANGED << rows, images, cancels, outcome, crashes, 
                                latest, batch, retried, blockers, toSave >>

ReadImages(self) == /\ pc[self] = "ReadImages"
                    /\ backup' = [backup EXCEPT ![self] = [i \in ItemsOf(tx[self]) |-> Image(tx[self], i)]]
                    /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                    /\ UNCHANGED << rows, txs, images, cancels, result, 
                                    decided, outcome, crashes, lost, stack, tx, 
                                    rollback, seen, view, latest, batch, 
                                    retried, blockers, toSave >>

ReadItems(self) == /\ pc[self] = "ReadItems"
                   /\ \/ /\ MayCancel(self)
                         /\ cancels' = cancels + 1
                         /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "cancelled"]
                         /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                         /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                         /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                         /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                         /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                         /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                         /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                      \/ /\ view' = [view EXCEPT ![self] = [i \in ItemsOf(tx[self]) |-> rows[i]]]
                         /\ pc' = [pc EXCEPT ![self] = "ReleaseItems"]
                         /\ UNCHANGED <<cancels, result, stack, tx, rollback, seen, backup>>
                   /\ UNCHANGED << rows, txs, images, decided, outcome, 
                                   crashes, lost, latest, batch, retried, 
                                   blockers, toSave >>

ReleaseItems(self) == /\ pc[self] = "ReleaseItems"
                      /\ \/ /\ MayCancel(self) /\ \E i \in ItemsOf(tx[self]) : view[self][i].owner = tx[self]
                            /\ cancels' = cancels + 1
                            /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "cancelled"]
                            /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                            /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                            /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                            /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                            /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                            /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                            /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                            /\ rows' = rows
                         \/ /\ IF \A i \in ItemsOf(tx[self]) : view[self][i].owner = tx[self] => rows[i] = view[self][i]
                                  THEN /\ rows' =       [i \in Items |->
                                                  IF i \notin ItemsOf(tx[self]) \/ view[self][i].owner # tx[self] THEN rows[i]
                                                  ELSE [Free EXCEPT !.val = IF Commits(seen[self].state) \/ ~rows[i].applied THEN rows[i].val ELSE backup[self][i]]]
                                       /\ pc' = [pc EXCEPT ![self] = "DeleteImages"]
                                  ELSE /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                                       /\ rows' = rows
                            /\ UNCHANGED <<cancels, result, stack, tx, rollback, seen, view, backup>>
                      /\ UNCHANGED << txs, images, decided, outcome, crashes, 
                                      lost, latest, batch, retried, blockers, 
                                      toSave >>

DeleteImages(self) == /\ pc[self] = "DeleteImages"
                      /\ images' = [images EXCEPT ![tx[self]] = [r \in DOMAIN Batches[tx[self]] |-> None]]
                      /\ pc' = [pc EXCEPT ![self] = "Finalise"]
                      /\ UNCHANGED << rows, txs, cancels, result, decided, 
                                      outcome, crashes, lost, stack, tx, 
                                      rollback, seen, view, backup, latest, 
                                      batch, retried, blockers, toSave >>

Finalise(self) == /\ pc[self] = "Finalise"
                  /\ IF ~Exists(tx[self])
                        THEN /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "notfound"]
                             /\ txs' = txs
                        ELSE /\ IF txs[tx[self]].version = seen[self].version
                                   THEN /\ txs' = [txs EXCEPT ![tx[self]] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF Commits(@) THEN "Committed" ELSE "RolledBack"]]
                                   ELSE /\ TRUE
                                        /\ txs' = txs
                             /\ result' = [result EXCEPT ![self] = Result(seen[self].state, rollback[self])]
                  /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                  /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                  /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                  /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                  /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                  /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                  /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                  /\ UNCHANGED << rows, images, cancels, decided, outcome, 
                                  crashes, lost, latest, batch, retried, 
                                  blockers, toSave >>

Complete(self) == Decide(self) \/ ReadImages(self) \/ ReadItems(self)
                     \/ ReleaseItems(self) \/ DeleteImages(self)
                     \/ Finalise(self)

Begin(self) == /\ pc[self] = "Begin"
               /\ IF self \in Quick
                     THEN /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                          /\ UNCHANGED << txs, latest >>
                     ELSE /\ txs' = [txs EXCEPT ![self] = [state |-> "Active", version |-> 1]]
                          /\ latest' = [latest EXCEPT ![self] = txs'[self]]
                          /\ pc' = [pc EXCEPT ![self] = "AddRequest"]
               /\ UNCHANGED << rows, images, cancels, result, decided, outcome, 
                               crashes, lost, stack, tx, rollback, seen, view, 
                               backup, batch, retried, blockers, toSave >>

AddRequest(self) == /\ pc[self] = "AddRequest"
                    /\ IF ~Exists(self)
                          THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                               /\ pc' = [pc EXCEPT ![self] = "Fail"]
                               /\ UNCHANGED << txs, latest, retried >>
                          ELSE /\ IF txs[self].version = latest[self].version
                                     THEN /\ txs' = [txs EXCEPT ![self] = [latest[self] EXCEPT !.version = @ + 1]]
                                          /\ latest' = [latest EXCEPT ![self] = txs'[self]]
                                          /\ retried' = [retried EXCEPT ![self] = FALSE]
                                          /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                          /\ UNCHANGED result
                                     ELSE /\ latest' = [latest EXCEPT ![self] = txs[self]]
                                          /\ result' = [result EXCEPT ![self] = Result(latest'[self].state, FALSE)]
                                          /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                          /\ UNCHANGED << txs, retried >>
                    /\ UNCHANGED << rows, images, cancels, decided, outcome, 
                                    crashes, lost, stack, tx, rollback, seen, 
                                    view, backup, batch, blockers, toSave >>

Acquire(self) == /\ pc[self] = "Acquire"
                 /\ \/ /\ MayCancel(self)
                       /\ cancels' = cancels + 1
                       /\ result' = [result EXCEPT ![self] = "conflicted"]
                       /\ pc' = [pc EXCEPT ![self] = "Fail"]
                       /\ UNCHANGED <<rows, decided, outcome, retried, blockers>>
                    \/ /\ IF self \notin Quick /\ (~Exists(self) \/ txs[self].state # "Active")
                             THEN /\ result' = [result EXCEPT ![self] = IF Exists(self) THEN "rolledback" ELSE "notfound"]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << rows, decided, outcome, 
                                                  retried, blockers >>
                             ELSE /\ IF \A i \in Batches[self][batch[self]] : rows[i].owner \in {None, self}
                                        THEN /\ IF self \in Quick
                                                   THEN /\ rows' = [i \in Items |-> IF i \in Batches[self][batch[self]] THEN [rows[i] EXCEPT !.val = @ \cup {self}] ELSE rows[i]]
                                                        /\ decided' = (decided \cup {self})
                                                        /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                                                        /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                   ELSE /\ rows' = [i \in Items |-> IF i \in Batches[self][batch[self]] THEN [rows[i] EXCEPT !.owner = self] ELSE rows[i]]
                                                        /\ pc' = [pc EXCEPT ![self] = "ReadBackup"]
                                                        /\ UNCHANGED << decided, 
                                                                        outcome >>
                                             /\ UNCHANGED << result, retried, 
                                                             blockers >>
                                        ELSE /\ IF retried[self]
                                                   THEN /\ result' = [result EXCEPT ![self] = "conflicted"]
                                                        /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                                        /\ UNCHANGED << retried, 
                                                                        blockers >>
                                                   ELSE /\ retried' = [retried EXCEPT ![self] = TRUE]
                                                        /\ blockers' = [blockers EXCEPT ![self] = {rows[i].owner : i \in Batches[self][batch[self]]} \ {None, self}]
                                                        /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                                                        /\ UNCHANGED result
                                             /\ UNCHANGED << rows, decided, 
                                                             outcome >>
                       /\ UNCHANGED cancels
                 /\ UNCHANGED << txs, images, crashes, lost, stack, tx, 
                                 rollback, seen, view, backup, latest, batch, 
                                 toSave >>

Resolve(self) == /\ pc[self] = "Resolve"
                 /\ IF blockers[self] # {}
                       THEN /\ \E b \in blockers[self]:
                                 /\ blockers' = [blockers EXCEPT ![self] = blockers[self] \ {b}]
                                 /\ IF ~Exists(b)
                                       THEN /\ result' = [result EXCEPT ![self] = "cancelled"]
                                            /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                            /\ UNCHANGED << stack, tx, 
                                                            rollback, seen, 
                                                            view, backup >>
                                       ELSE /\ \/ /\ TRUE
                                                  /\ pc' = [pc EXCEPT ![self] = "Resolved"]
                                                  /\ UNCHANGED <<stack, tx, rollback, seen, view, backup>>
                                               \/ /\ /\ rollback' = [rollback EXCEPT ![self] = txs[b].state # "Committing"]
                                                     /\ seen' = [seen EXCEPT ![self] = txs[b]]
                                                     /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                                              pc        |->  "Resolved",
                                                                                              view      |->  view[self],
                                                                                              backup    |->  backup[self],
                                                                                              tx        |->  tx[self],
                                                                                              rollback  |->  rollback[self],
                                                                                              seen      |->  seen[self] ] >>
                                                                                          \o stack[self]]
                                                     /\ tx' = [tx EXCEPT ![self] = b]
                                                  /\ view' = [view EXCEPT ![self] = <<>>]
                                                  /\ backup' = [backup EXCEPT ![self] = <<>>]
                                                  /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                            /\ UNCHANGED result
                       ELSE /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                            /\ UNCHANGED << result, stack, tx, rollback, seen, 
                                            view, backup, blockers >>
                 /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                                 crashes, lost, latest, batch, retried, toSave >>

Resolved(self) == /\ pc[self] = "Resolved"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = None]
                             /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                  /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                                  crashes, lost, stack, tx, rollback, seen, 
                                  view, backup, latest, batch, retried, 
                                  blockers, toSave >>

ReadBackup(self) == /\ pc[self] = "ReadBackup"
                    /\ toSave' = [toSave EXCEPT ![self] = [i \in {j \in Batches[self][batch[self]] : rows[j].owner = self} |-> rows[i].val]]
                    /\ pc' = [pc EXCEPT ![self] = "SaveBackup"]
                    /\ UNCHANGED << rows, txs, images, cancels, result, 
                                    decided, outcome, crashes, lost, stack, tx, 
                                    rollback, seen, view, backup, latest, 
                                    batch, retried, blockers >>

SaveBackup(self) == /\ pc[self] = "SaveBackup"
                    /\ IF DOMAIN toSave[self] # {} /\ images[self][batch[self]] = None
                          THEN /\ images' = [images EXCEPT ![self][batch[self]] = toSave[self]]
                          ELSE /\ TRUE
                               /\ UNCHANGED images
                    /\ pc' = [pc EXCEPT ![self] = "Check"]
                    /\ UNCHANGED << rows, txs, cancels, result, decided, 
                                    outcome, crashes, lost, stack, tx, 
                                    rollback, seen, view, backup, latest, 
                                    batch, retried, blockers, toSave >>

Check(self) == /\ pc[self] = "Check"
               /\ IF ~Exists(self)
                     THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                          /\ pc' = [pc EXCEPT ![self] = "Revert"]
                          /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                          backup, latest >>
                     ELSE /\ latest' = [latest EXCEPT ![self] = txs[self]]
                          /\ IF latest'[self].state # "Active"
                                THEN /\ /\ rollback' = [rollback EXCEPT ![self] = ~Commits(latest'[self].state)]
                                        /\ seen' = [seen EXCEPT ![self] = latest'[self]]
                                        /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                                 pc        |->  "Finished",
                                                                                 view      |->  view[self],
                                                                                 backup    |->  backup[self],
                                                                                 tx        |->  tx[self],
                                                                                 rollback  |->  rollback[self],
                                                                                 seen      |->  seen[self] ] >>
                                                                             \o stack[self]]
                                        /\ tx' = [tx EXCEPT ![self] = self]
                                     /\ view' = [view EXCEPT ![self] = <<>>]
                                     /\ backup' = [backup EXCEPT ![self] = <<>>]
                                     /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                ELSE /\ pc' = [pc EXCEPT ![self] = "Apply"]
                                     /\ UNCHANGED << stack, tx, rollback, seen, 
                                                     view, backup >>
                          /\ UNCHANGED result
               /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                               crashes, lost, batch, retried, blockers, toSave >>

Finished(self) == /\ pc[self] = "Finished"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = "rolledback"]
                             /\ pc' = [pc EXCEPT ![self] = "Revert"]
                  /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                                  crashes, lost, stack, tx, rollback, seen, 
                                  view, backup, latest, batch, retried, 
                                  blockers, toSave >>

Revert(self) == /\ pc[self] = "Revert"
                /\ IF \A i \in Batches[self][batch[self]] : rows[i].owner = self /\ ~rows[i].applied
                      THEN /\ rows' = [i \in Items |-> IF i \in Batches[self][batch[self]] THEN [rows[i] EXCEPT !.owner = None] ELSE rows[i]]
                      ELSE /\ TRUE
                           /\ rows' = rows
                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                /\ UNCHANGED << txs, images, cancels, result, decided, outcome, 
                                crashes, lost, stack, tx, rollback, seen, view, 
                                backup, latest, batch, retried, blockers, 
                                toSave >>

Apply(self) == /\ pc[self] = "Apply"
               /\ \/ /\ MayCancel(self)
                     /\ cancels' = cancels + 1
                     /\ result' = [result EXCEPT ![self] = "cancelled"]
                     /\ pc' = [pc EXCEPT ![self] = "Fail"]
                     /\ UNCHANGED <<rows, stack, tx, rollback, seen, view, backup, batch, toSave>>
                  \/ /\ IF \A i \in Batches[self][batch[self]] : rows[i].owner = self /\ ~rows[i].applied
                           THEN /\ rows' =       [i \in Items |->
                                           IF i \in Batches[self][batch[self]] THEN [rows[i] EXCEPT !.val = @ \cup {self}, !.applied = TRUE] ELSE rows[i]]
                                /\ toSave' = [toSave EXCEPT ![self] = <<>>]
                                /\ IF batch[self] < Len(Batches[self])
                                      THEN /\ batch' = [batch EXCEPT ![self] = batch[self] + 1]
                                           /\ pc' = [pc EXCEPT ![self] = "AddRequest"]
                                           /\ UNCHANGED << stack, tx, rollback, 
                                                           seen, view, backup >>
                                      ELSE /\ /\ rollback' = [rollback EXCEPT ![self] = FALSE]
                                              /\ seen' = [seen EXCEPT ![self] = latest[self]]
                                              /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                                       pc        |->  "Committed",
                                                                                       view      |->  view[self],
                                                                                       backup    |->  backup[self],
                                                                                       tx        |->  tx[self],
                                                                                       rollback  |->  rollback[self],
                                                                                       seen      |->  seen[self] ] >>
                                                                                   \o stack[self]]
                                              /\ tx' = [tx EXCEPT ![self] = self]
                                           /\ view' = [view EXCEPT ![self] = <<>>]
                                           /\ backup' = [backup EXCEPT ![self] = <<>>]
                                           /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                           /\ batch' = batch
                                /\ UNCHANGED result
                           ELSE /\ result' = [result EXCEPT ![self] = "cancelled"]
                                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                /\ UNCHANGED << rows, stack, tx, rollback, 
                                                seen, view, backup, batch, 
                                                toSave >>
                     /\ UNCHANGED cancels
               /\ UNCHANGED << txs, images, decided, outcome, crashes, lost, 
                               latest, retried, blockers >>

Committed(self) == /\ pc[self] = "Committed"
                   /\ IF result[self] = "ok"
                         THEN /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                              /\ pc' = [pc EXCEPT ![self] = "Done"]
                         ELSE /\ TRUE
                              /\ pc' = [pc EXCEPT ![self] = "Fail"]
                              /\ UNCHANGED outcome
                   /\ UNCHANGED << rows, txs, images, cancels, result, decided, 
                                   crashes, lost, stack, tx, rollback, seen, 
                                   view, backup, latest, batch, retried, 
                                   blockers, toSave >>

Fail(self) == /\ pc[self] = "Fail"
              /\ IF self \in Quick
                    THEN /\ outcome' = [outcome EXCEPT ![self] = "threw"]
                         /\ pc' = [pc EXCEPT ![self] = "Done"]
                         /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                         backup >>
                    ELSE /\ /\ rollback' = [rollback EXCEPT ![self] = TRUE]
                            /\ seen' = [seen EXCEPT ![self] = latest[self]]
                            /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                     pc        |->  "Failed",
                                                                     view      |->  view[self],
                                                                     backup    |->  backup[self],
                                                                     tx        |->  tx[self],
                                                                     rollback  |->  rollback[self],
                                                                     seen      |->  seen[self] ] >>
                                                                 \o stack[self]]
                            /\ tx' = [tx EXCEPT ![self] = self]
                         /\ view' = [view EXCEPT ![self] = <<>>]
                         /\ backup' = [backup EXCEPT ![self] = <<>>]
                         /\ pc' = [pc EXCEPT ![self] = "Decide"]
                         /\ UNCHANGED outcome
              /\ UNCHANGED << rows, txs, images, cancels, result, decided, 
                              crashes, lost, latest, batch, retried, blockers, 
                              toSave >>

Failed(self) == /\ pc[self] = "Failed"
                /\ outcome' = [outcome EXCEPT ![self] = IF result[self] = "committed" /\ ReportsCommit THEN "ok" ELSE "threw"]
                /\ pc' = [pc EXCEPT ![self] = "Done"]
                /\ UNCHANGED << rows, txs, images, cancels, result, decided, 
                                crashes, lost, stack, tx, rollback, seen, view, 
                                backup, latest, batch, retried, blockers, 
                                toSave >>

Client(self) == Begin(self) \/ AddRequest(self) \/ Acquire(self)
                   \/ Resolve(self) \/ Resolved(self) \/ ReadBackup(self)
                   \/ SaveBackup(self) \/ Check(self) \/ Finished(self)
                   \/ Revert(self) \/ Apply(self) \/ Committed(self)
                   \/ Fail(self) \/ Failed(self)

Look(self) == /\ pc[self] = "Look"
              /\ \E x \in {y \in Clients : Exists(y)}:
                   IF Final(txs[x].state)
                      THEN /\ txs' = [txs EXCEPT ![x] = None]
                           /\ pc' = [pc EXCEPT ![self] = "Look"]
                           /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                           backup >>
                      ELSE /\ /\ rollback' = [rollback EXCEPT ![self] = txs[x].state # "Committing"]
                              /\ seen' = [seen EXCEPT ![self] = txs[x]]
                              /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                       pc        |->  "Look",
                                                                       view      |->  view[self],
                                                                       backup    |->  backup[self],
                                                                       tx        |->  tx[self],
                                                                       rollback  |->  rollback[self],
                                                                       seen      |->  seen[self] ] >>
                                                                   \o stack[self]]
                              /\ tx' = [tx EXCEPT ![self] = x]
                           /\ view' = [view EXCEPT ![self] = <<>>]
                           /\ backup' = [backup EXCEPT ![self] = <<>>]
                           /\ pc' = [pc EXCEPT ![self] = "Decide"]
                           /\ txs' = txs
              /\ UNCHANGED << rows, images, cancels, result, decided, outcome, 
                              crashes, lost, latest, batch, retried, blockers, 
                              toSave >>

Housekeeper(self) == Look(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in ProcSet: Complete(self))
           \/ (\E self \in Clients: Client(self))
           \/ (\E self \in Housekeepers: Housekeeper(self))
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ \A self \in Clients : WF_vars(Client(self)) /\ WF_vars(Complete(self))
        /\ \A self \in Housekeepers : WF_vars(Housekeeper(self)) /\ WF_vars(Complete(self))

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION

\* A client stops for ever, at any point
Crash(c) ==
  /\ crashes < MaxCrashes /\ pc[c] # "Done"
  /\ crashes' = crashes + 1
  /\ pc' = [pc EXCEPT ![c] = "Done"]
  /\ stack' = [stack EXCEPT ![c] = <<>>]
  /\ UNCHANGED <<rows, txs, images, cancels, lost, result, decided, outcome, tx, rollback, seen, view, backup,
                 latest, batch, retried, blockers, toSave>>

NextOrCrash == Next \/ \E c \in Clients : Crash(c)
Clean == \A i \in Items : rows[i].owner = None

\* Procedure calls are part of the process that makes them
Fairness ==
  /\ \A p \in Clients \cup Housekeepers : WF_vars(Complete(p))
  /\ \A c \in Clients : WF_vars(Client(c))
  /\ \A h \in Housekeepers : WF_vars(Housekeeper(h))
FairSpec == Init /\ [][NextOrCrash]_vars /\ Fairness

(* What it means to be correct *)

\* An item holds exactly what was written by transactions that have committed, except
\* that a transaction still in progress can have added its own write under its lock.
ItemsAreRight ==
  \A i \in Items :
    LET others == {c \in decided : i \in ItemsOf(c)} \ {rows[i].owner}
    IN rows[i].val = IF rows[i].applied THEN others \cup {rows[i].owner} ELSE others

\* If a transaction has committed, then every lock it still has is on an item it has written
AllOrNothing == \A i \in Items : rows[i].owner \in decided => rows[i].applied

\* Whoever finds a locked item can find out who locked it, and finish that transaction
NoStrandedLocks == \A i \in Items : rows[i].owner # None => Exists(rows[i].owner) /\ ~Final(txs[rows[i].owner].state)

\* A call says it succeeded if it committed, and only then
CallersAreToldTheTruth == \A c \in Clients : outcome[c] # None => (outcome[c] = "ok" <=> c \in decided)

\* Every call ends
CallsEnd == \A c \in Clients : <>(pc[c] = "Done")

\* No item stays locked, even if whoever locked it has crashed. This needs housekeeping, or
\* another write to the item.
LocksEnd == \A i \in Items : []<>(rows[i].owner = None)

Symmetry == Permutations(Housekeepers)
=============================================================================
