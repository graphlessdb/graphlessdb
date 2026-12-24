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
  CleansUpLater,   \* once the outcome is decided, failing to clean up is not an error
  SavesIfActive    \* a backup is only saved if the transaction is active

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
  known = [c \in Clients |-> None],                                \* what each client last saw of its own transaction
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

macro Remember()
begin
  if tx = self then known[self] := txs[tx]; end if;
end macro;

\* CompleteTransactionAsync. `seen` is the transaction as it was last read.
procedure Complete(tx = None, rollback = FALSE, seen = None)
variables view = <<>>, backup = <<>>, unread = {}, trouble = None;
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
        seen := txs[tx];
        Remember();
      or
        await lost < MaxLost;
        lost := lost + 1;
        result[self] := "cancelled";
        return;
      end either;
    elsif txs[tx].state = "Active" then
      seen := txs[tx];
      Remember();
      goto Decide;
    else
      Remember();
      result[self] := Result(txs[tx].state, rollback);
      return;
    end if;
  elsif Final(seen.state) then
    result[self] := Result(seen.state, rollback);
    return;
  end if;
ReadImages:
  backup := [i \in ItemsOf(tx) |-> Image(tx, i)];
  unread := ItemsOf(tx);
\* In any number of requests at once, each for some of the items
ReadItems:
  while unread # {} do
    either
      await MayCancel(self);
      cancels := cancels + 1;
      result[self] := IF CleansUpLater THEN Result(seen.state, rollback) ELSE "cancelled";
      return;
    or
      with read \in (SUBSET unread) \ {{}} do
        view := [i \in DOMAIN view \cup {j \in read : rows[j].owner = tx} |-> IF i \in read THEN rows[i] ELSE view[i]];
        unread := unread \ read;
      end with;
    end either;
  end while;
\* The same
ReleaseItems:
  while DOMAIN view # {} do
    with released \in (SUBSET DOMAIN view) \ {{}} do
      either
        await MayCancel(self);
        cancels := cancels + 1;
        trouble := "busy";
      or
        if \A i \in released : rows[i] = view[i] then
          rows := [i \in Items |->
            IF i \notin released THEN rows[i]
            ELSE [Free EXCEPT !.val = IF Commits(seen.state) \/ ~rows[i].applied THEN rows[i].val ELSE backup[i]]];
        else
          trouble := "changed"; \* another process changed an item first
        end if;
      end either;
      view := [i \in DOMAIN view \ released |-> view[i]];
    end with;
  end while;
  if trouble # None then
    either
      trouble := None;
      unread := ItemsOf(tx);
      goto ReadItems;
    or
      await trouble = "busy";
      result[self] := IF CleansUpLater THEN Result(seen.state, rollback) ELSE "cancelled";
      return;
    end either;
  end if;
DeleteImages:
  while \E r \in DOMAIN images[tx] : images[tx][r] # None do
    with r \in {n \in DOMAIN images[tx] : images[tx][n] # None} do
      images[tx][r] := None;
    end with;
  end while;
Finalise:
  if ~Exists(tx) then
    result[self] := IF CleansUpLater THEN Result(seen.state, rollback) ELSE "notfound";
  else
    if txs[tx].version = seen.version then
      txs[tx] := [seen EXCEPT !.version = @ + 1, !.state = IF Commits(@) THEN "Committed" ELSE "RolledBack"];
    end if;
    Remember();
    result[self] := Result(seen.state, rollback);
  end if;
  return;
end procedure;

\* TransactWriteItemsAsync
fair process Client \in Clients
variables
  batch = 1, locking = {}, retried = FALSE, blockers = {}, toSave = <<>>;
begin
Begin:
  if self \in Quick then
    goto Acquire;
  else
    txs[self] := [state |-> "Active", version |-> 1];
    known[self] := txs[self];
  end if;
AddRequest:
  if ~Exists(self) then
    result[self] := "notfound";
    goto Fail;
  elsif txs[self].version = known[self].version then
    txs[self] := [known[self] EXCEPT !.version = @ + 1];
    known[self] := txs[self];
    retried := FALSE;
    locking := Batches[self][batch];
  else
    known[self] := txs[self];
    result[self] := Result(known[self].state, FALSE);
    goto Fail;
  end if;
Acquire:
  either
    await MayCancel(self);
    cancels := cancels + 1;
    if retried \/ self \in Quick then
      result[self] := "conflicted";
      goto Fail;
    else
      retried := TRUE;
      locking := Batches[self][batch];
      goto Acquire;
    end if;
  or
    if self \notin Quick /\ (~Exists(self) \/ txs[self].state # "Active") then
      if Exists(self) then known[self] := txs[self]; end if;
      result[self] := IF Exists(self) THEN "rolledback" ELSE "notfound";
      goto Fail;
    else
    \* A quick write is one request. Otherwise there can be several, each to lock some of the items.
    with wanted \in IF self \in Quick THEN {Batches[self][batch]} ELSE (SUBSET locking) \ {{}} do
      if \A i \in wanted : rows[i].owner \in {None, self} then
        if self \in Quick then
          rows := [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.val = @ \cup {self}] ELSE rows[i]];
          decided := decided \cup {self};
          outcome[self] := "ok";
          goto Done;
        else
          rows := [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.owner = self] ELSE rows[i]];
          locking := locking \ wanted;
          if locking = {} then goto ReadBackup; else goto Acquire; end if;
        end if;
      elsif retried then
        result[self] := "conflicted";
        goto Fail;
      else
        retried := TRUE;
        locking := Batches[self][batch];
        blockers := {rows[i].owner : i \in wanted} \ {None, self};
        goto Resolve;
      end if;
    end with;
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
  either
    await SavesIfActive /\ DOMAIN toSave # {} /\ MayCancel(self);
    cancels := cancels + 1;
    result[self] := "cancelled";
    goto Fail;
  or
    if DOMAIN toSave # {} /\ images[self][batch] = None /\ (SavesIfActive => Exists(self) /\ txs[self].state = "Active") then
      images[self][batch] := toSave;
    end if;
  end either;
Check:
  if ~Exists(self) then
    result[self] := "notfound";
    goto Revert;
  else
    known[self] := txs[self];
    if known[self].state # "Active" then
      call Complete(self, ~Commits(known[self].state), known[self]);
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
        call Complete(self, FALSE, known[self]);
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
  end if;
Fail:
  if self \in Quick then
    outcome[self] := "threw";
    goto Done;
  else
    call Complete(self, TRUE, known[self]);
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
VARIABLES pc, rows, txs, images, cancels, known, result, decided, outcome, 
          crashes, lost, stack

(* define statement *)
Exists(t) == txs[t] # None

MayCancel(p) == cancels < MaxCancels /\ \E q \in (Clients \cup Housekeepers) \ {p} : pc[q] \notin {"Done", "Look"}
Image(t, i) ==
  LET saved == {r \in DOMAIN Batches[t] : images[t][r] # None /\ i \in DOMAIN images[t][r]}
  IN IF saved = {} THEN None ELSE images[t][CHOOSE r \in saved : TRUE][i]

Result(state, rollback) ==
  IF Commits(state) = ~rollback THEN "ok" ELSE IF rollback THEN "committed" ELSE "rolledback"

VARIABLES tx, rollback, seen, view, backup, unread, trouble, batch, locking, 
          retried, blockers, toSave

vars == << pc, rows, txs, images, cancels, known, result, decided, outcome, 
           crashes, lost, stack, tx, rollback, seen, view, backup, unread, 
           trouble, batch, locking, retried, blockers, toSave >>

ProcSet == (Clients) \cup (Housekeepers)

Init == (* Global variables *)
        /\ rows = [i \in Items |-> Free]
        /\ txs = [t \in Clients |-> None]
        /\ images = [t \in Clients |-> [r \in DOMAIN Batches[t] |-> None]]
        /\ cancels = 0
        /\ known = [c \in Clients |-> None]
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
        /\ unread = [ self \in ProcSet |-> {}]
        /\ trouble = [ self \in ProcSet |-> None]
        (* Process Client *)
        /\ batch = [self \in Clients |-> 1]
        /\ locking = [self \in Clients |-> {}]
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
                                      /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                                      /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
                                      /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                      /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                      /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                      /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                      /\ UNCHANGED << txs, known, decided, 
                                                      lost >>
                                 ELSE /\ IF txs[tx[self]].version = seen[self].version
                                            THEN /\ IF ~rollback[self]
                                                       THEN /\ decided' = (decided \cup {tx[self]})
                                                       ELSE /\ TRUE
                                                            /\ UNCHANGED decided
                                                 /\ txs' = [txs EXCEPT ![tx[self]] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF rollback[self] THEN "RollingBack" ELSE "Committing"]]
                                                 /\ \/ /\ seen' = [seen EXCEPT ![self] = txs'[tx[self]]]
                                                       /\ IF tx[self] = self
                                                             THEN /\ known' = [known EXCEPT ![self] = txs'[tx[self]]]
                                                             ELSE /\ TRUE
                                                                  /\ known' = known
                                                       /\ pc' = [pc EXCEPT ![self] = "ReadImages"]
                                                       /\ UNCHANGED <<result, lost, stack, tx, rollback, view, backup, unread, trouble>>
                                                    \/ /\ lost < MaxLost
                                                       /\ lost' = lost + 1
                                                       /\ result' = [result EXCEPT ![self] = "cancelled"]
                                                       /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                                       /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                                       /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                                       /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                                                       /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
                                                       /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                                       /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                                       /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                                       /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                                       /\ known' = known
                                            ELSE /\ IF txs[tx[self]].state = "Active"
                                                       THEN /\ seen' = [seen EXCEPT ![self] = txs[tx[self]]]
                                                            /\ IF tx[self] = self
                                                                  THEN /\ known' = [known EXCEPT ![self] = txs[tx[self]]]
                                                                  ELSE /\ TRUE
                                                                       /\ known' = known
                                                            /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                                            /\ UNCHANGED << result, 
                                                                            stack, 
                                                                            tx, 
                                                                            rollback, 
                                                                            view, 
                                                                            backup, 
                                                                            unread, 
                                                                            trouble >>
                                                       ELSE /\ IF tx[self] = self
                                                                  THEN /\ known' = [known EXCEPT ![self] = txs[tx[self]]]
                                                                  ELSE /\ TRUE
                                                                       /\ known' = known
                                                            /\ result' = [result EXCEPT ![self] = Result(txs[tx[self]].state, rollback[self])]
                                                            /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                                            /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                                            /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                                            /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                                                            /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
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
                                      /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                                      /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
                                      /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                      /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                      /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                      /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                 ELSE /\ pc' = [pc EXCEPT ![self] = "ReadImages"]
                                      /\ UNCHANGED << result, stack, tx, 
                                                      rollback, seen, view, 
                                                      backup, unread, trouble >>
                           /\ UNCHANGED << txs, known, decided, lost >>
                /\ UNCHANGED << rows, images, cancels, outcome, crashes, batch, 
                                locking, retried, blockers, toSave >>

ReadImages(self) == /\ pc[self] = "ReadImages"
                    /\ backup' = [backup EXCEPT ![self] = [i \in ItemsOf(tx[self]) |-> Image(tx[self], i)]]
                    /\ unread' = [unread EXCEPT ![self] = ItemsOf(tx[self])]
                    /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                    /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                    decided, outcome, crashes, lost, stack, tx, 
                                    rollback, seen, view, trouble, batch, 
                                    locking, retried, blockers, toSave >>

ReadItems(self) == /\ pc[self] = "ReadItems"
                   /\ IF unread[self] # {}
                         THEN /\ \/ /\ MayCancel(self)
                                    /\ cancels' = cancels + 1
                                    /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "cancelled"]
                                    /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                    /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                    /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                    /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                                    /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
                                    /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                    /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                    /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                    /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                 \/ /\ \E read \in (SUBSET unread[self]) \ {{}}:
                                         /\ view' = [view EXCEPT ![self] = [i \in DOMAIN view[self] \cup {j \in read : rows[j].owner = tx[self]} |-> IF i \in read THEN rows[i] ELSE view[self][i]]]
                                         /\ unread' = [unread EXCEPT ![self] = unread[self] \ read]
                                    /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                                    /\ UNCHANGED <<cancels, result, stack, tx, rollback, seen, backup, trouble>>
                         ELSE /\ pc' = [pc EXCEPT ![self] = "ReleaseItems"]
                              /\ UNCHANGED << cancels, result, stack, tx, 
                                              rollback, seen, view, backup, 
                                              unread, trouble >>
                   /\ UNCHANGED << rows, txs, images, known, decided, outcome, 
                                   crashes, lost, batch, locking, retried, 
                                   blockers, toSave >>

ReleaseItems(self) == /\ pc[self] = "ReleaseItems"
                      /\ IF DOMAIN view[self] # {}
                            THEN /\ \E released \in (SUBSET DOMAIN view[self]) \ {{}}:
                                      /\ \/ /\ MayCancel(self)
                                            /\ cancels' = cancels + 1
                                            /\ trouble' = [trouble EXCEPT ![self] = "busy"]
                                            /\ rows' = rows
                                         \/ /\ IF \A i \in released : rows[i] = view[self][i]
                                                  THEN /\ rows' =       [i \in Items |->
                                                                  IF i \notin released THEN rows[i]
                                                                  ELSE [Free EXCEPT !.val = IF Commits(seen[self].state) \/ ~rows[i].applied THEN rows[i].val ELSE backup[self][i]]]
                                                       /\ UNCHANGED trouble
                                                  ELSE /\ trouble' = [trouble EXCEPT ![self] = "changed"]
                                                       /\ rows' = rows
                                            /\ UNCHANGED cancels
                                      /\ view' = [view EXCEPT ![self] = [i \in DOMAIN view[self] \ released |-> view[self][i]]]
                                 /\ pc' = [pc EXCEPT ![self] = "ReleaseItems"]
                                 /\ UNCHANGED << result, stack, tx, rollback, 
                                                 seen, backup, unread >>
                            ELSE /\ IF trouble[self] # None
                                       THEN /\ \/ /\ trouble' = [trouble EXCEPT ![self] = None]
                                                  /\ unread' = [unread EXCEPT ![self] = ItemsOf(tx[self])]
                                                  /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                                                  /\ UNCHANGED <<result, stack, tx, rollback, seen, view, backup>>
                                               \/ /\ trouble[self] = "busy"
                                                  /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "cancelled"]
                                                  /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                                                  /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                                                  /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                                                  /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                                                  /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
                                                  /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                                                  /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                                                  /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                                                  /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                                       ELSE /\ pc' = [pc EXCEPT ![self] = "DeleteImages"]
                                            /\ UNCHANGED << result, stack, tx, 
                                                            rollback, seen, 
                                                            view, backup, 
                                                            unread, trouble >>
                                 /\ UNCHANGED << rows, cancels >>
                      /\ UNCHANGED << txs, images, known, decided, outcome, 
                                      crashes, lost, batch, locking, retried, 
                                      blockers, toSave >>

DeleteImages(self) == /\ pc[self] = "DeleteImages"
                      /\ IF \E r \in DOMAIN images[tx[self]] : images[tx[self]][r] # None
                            THEN /\ \E r \in {n \in DOMAIN images[tx[self]] : images[tx[self]][n] # None}:
                                      images' = [images EXCEPT ![tx[self]][r] = None]
                                 /\ pc' = [pc EXCEPT ![self] = "DeleteImages"]
                            ELSE /\ pc' = [pc EXCEPT ![self] = "Finalise"]
                                 /\ UNCHANGED images
                      /\ UNCHANGED << rows, txs, cancels, known, result, 
                                      decided, outcome, crashes, lost, stack, 
                                      tx, rollback, seen, view, backup, unread, 
                                      trouble, batch, locking, retried, 
                                      blockers, toSave >>

Finalise(self) == /\ pc[self] = "Finalise"
                  /\ IF ~Exists(tx[self])
                        THEN /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "notfound"]
                             /\ UNCHANGED << txs, known >>
                        ELSE /\ IF txs[tx[self]].version = seen[self].version
                                   THEN /\ txs' = [txs EXCEPT ![tx[self]] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF Commits(@) THEN "Committed" ELSE "RolledBack"]]
                                   ELSE /\ TRUE
                                        /\ txs' = txs
                             /\ IF tx[self] = self
                                   THEN /\ known' = [known EXCEPT ![self] = txs'[tx[self]]]
                                   ELSE /\ TRUE
                                        /\ known' = known
                             /\ result' = [result EXCEPT ![self] = Result(seen[self].state, rollback[self])]
                  /\ pc' = [pc EXCEPT ![self] = Head(stack[self]).pc]
                  /\ view' = [view EXCEPT ![self] = Head(stack[self]).view]
                  /\ backup' = [backup EXCEPT ![self] = Head(stack[self]).backup]
                  /\ unread' = [unread EXCEPT ![self] = Head(stack[self]).unread]
                  /\ trouble' = [trouble EXCEPT ![self] = Head(stack[self]).trouble]
                  /\ tx' = [tx EXCEPT ![self] = Head(stack[self]).tx]
                  /\ rollback' = [rollback EXCEPT ![self] = Head(stack[self]).rollback]
                  /\ seen' = [seen EXCEPT ![self] = Head(stack[self]).seen]
                  /\ stack' = [stack EXCEPT ![self] = Tail(stack[self])]
                  /\ UNCHANGED << rows, images, cancels, decided, outcome, 
                                  crashes, lost, batch, locking, retried, 
                                  blockers, toSave >>

Complete(self) == Decide(self) \/ ReadImages(self) \/ ReadItems(self)
                     \/ ReleaseItems(self) \/ DeleteImages(self)
                     \/ Finalise(self)

Begin(self) == /\ pc[self] = "Begin"
               /\ IF self \in Quick
                     THEN /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                          /\ UNCHANGED << txs, known >>
                     ELSE /\ txs' = [txs EXCEPT ![self] = [state |-> "Active", version |-> 1]]
                          /\ known' = [known EXCEPT ![self] = txs'[self]]
                          /\ pc' = [pc EXCEPT ![self] = "AddRequest"]
               /\ UNCHANGED << rows, images, cancels, result, decided, outcome, 
                               crashes, lost, stack, tx, rollback, seen, view, 
                               backup, unread, trouble, batch, locking, 
                               retried, blockers, toSave >>

AddRequest(self) == /\ pc[self] = "AddRequest"
                    /\ IF ~Exists(self)
                          THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                               /\ pc' = [pc EXCEPT ![self] = "Fail"]
                               /\ UNCHANGED << txs, known, locking, retried >>
                          ELSE /\ IF txs[self].version = known[self].version
                                     THEN /\ txs' = [txs EXCEPT ![self] = [known[self] EXCEPT !.version = @ + 1]]
                                          /\ known' = [known EXCEPT ![self] = txs'[self]]
                                          /\ retried' = [retried EXCEPT ![self] = FALSE]
                                          /\ locking' = [locking EXCEPT ![self] = Batches[self][batch[self]]]
                                          /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                          /\ UNCHANGED result
                                     ELSE /\ known' = [known EXCEPT ![self] = txs[self]]
                                          /\ result' = [result EXCEPT ![self] = Result(known'[self].state, FALSE)]
                                          /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                          /\ UNCHANGED << txs, locking, 
                                                          retried >>
                    /\ UNCHANGED << rows, images, cancels, decided, outcome, 
                                    crashes, lost, stack, tx, rollback, seen, 
                                    view, backup, unread, trouble, batch, 
                                    blockers, toSave >>

Acquire(self) == /\ pc[self] = "Acquire"
                 /\ \/ /\ MayCancel(self)
                       /\ cancels' = cancels + 1
                       /\ IF retried[self] \/ self \in Quick
                             THEN /\ result' = [result EXCEPT ![self] = "conflicted"]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << locking, retried >>
                             ELSE /\ retried' = [retried EXCEPT ![self] = TRUE]
                                  /\ locking' = [locking EXCEPT ![self] = Batches[self][batch[self]]]
                                  /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                  /\ UNCHANGED result
                       /\ UNCHANGED <<rows, known, decided, outcome, blockers>>
                    \/ /\ IF self \notin Quick /\ (~Exists(self) \/ txs[self].state # "Active")
                             THEN /\ IF Exists(self)
                                        THEN /\ known' = [known EXCEPT ![self] = txs[self]]
                                        ELSE /\ TRUE
                                             /\ known' = known
                                  /\ result' = [result EXCEPT ![self] = IF Exists(self) THEN "rolledback" ELSE "notfound"]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << rows, decided, outcome, 
                                                  locking, retried, blockers >>
                             ELSE /\ \E wanted \in IF self \in Quick THEN {Batches[self][batch[self]]} ELSE (SUBSET locking[self]) \ {{}}:
                                       IF \A i \in wanted : rows[i].owner \in {None, self}
                                          THEN /\ IF self \in Quick
                                                     THEN /\ rows' = [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.val = @ \cup {self}] ELSE rows[i]]
                                                          /\ decided' = (decided \cup {self})
                                                          /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                                                          /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                          /\ UNCHANGED locking
                                                     ELSE /\ rows' = [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.owner = self] ELSE rows[i]]
                                                          /\ locking' = [locking EXCEPT ![self] = locking[self] \ wanted]
                                                          /\ IF locking'[self] = {}
                                                                THEN /\ pc' = [pc EXCEPT ![self] = "ReadBackup"]
                                                                ELSE /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                                          /\ UNCHANGED << decided, 
                                                                          outcome >>
                                               /\ UNCHANGED << result, retried, 
                                                               blockers >>
                                          ELSE /\ IF retried[self]
                                                     THEN /\ result' = [result EXCEPT ![self] = "conflicted"]
                                                          /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                                          /\ UNCHANGED << locking, 
                                                                          retried, 
                                                                          blockers >>
                                                     ELSE /\ retried' = [retried EXCEPT ![self] = TRUE]
                                                          /\ locking' = [locking EXCEPT ![self] = Batches[self][batch[self]]]
                                                          /\ blockers' = [blockers EXCEPT ![self] = {rows[i].owner : i \in wanted} \ {None, self}]
                                                          /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                                                          /\ UNCHANGED result
                                               /\ UNCHANGED << rows, decided, 
                                                               outcome >>
                                  /\ known' = known
                       /\ UNCHANGED cancels
                 /\ UNCHANGED << txs, images, crashes, lost, stack, tx, 
                                 rollback, seen, view, backup, unread, trouble, 
                                 batch, toSave >>

Resolve(self) == /\ pc[self] = "Resolve"
                 /\ IF blockers[self] # {}
                       THEN /\ \E b \in blockers[self]:
                                 /\ blockers' = [blockers EXCEPT ![self] = blockers[self] \ {b}]
                                 /\ IF ~Exists(b)
                                       THEN /\ result' = [result EXCEPT ![self] = "cancelled"]
                                            /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                            /\ UNCHANGED << stack, tx, 
                                                            rollback, seen, 
                                                            view, backup, 
                                                            unread, trouble >>
                                       ELSE /\ \/ /\ TRUE
                                                  /\ pc' = [pc EXCEPT ![self] = "Resolved"]
                                                  /\ UNCHANGED <<stack, tx, rollback, seen, view, backup, unread, trouble>>
                                               \/ /\ /\ rollback' = [rollback EXCEPT ![self] = txs[b].state # "Committing"]
                                                     /\ seen' = [seen EXCEPT ![self] = txs[b]]
                                                     /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                                              pc        |->  "Resolved",
                                                                                              view      |->  view[self],
                                                                                              backup    |->  backup[self],
                                                                                              unread    |->  unread[self],
                                                                                              trouble   |->  trouble[self],
                                                                                              tx        |->  tx[self],
                                                                                              rollback  |->  rollback[self],
                                                                                              seen      |->  seen[self] ] >>
                                                                                          \o stack[self]]
                                                     /\ tx' = [tx EXCEPT ![self] = b]
                                                  /\ view' = [view EXCEPT ![self] = <<>>]
                                                  /\ backup' = [backup EXCEPT ![self] = <<>>]
                                                  /\ unread' = [unread EXCEPT ![self] = {}]
                                                  /\ trouble' = [trouble EXCEPT ![self] = None]
                                                  /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                            /\ UNCHANGED result
                       ELSE /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                            /\ UNCHANGED << result, stack, tx, rollback, seen, 
                                            view, backup, unread, trouble, 
                                            blockers >>
                 /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                 outcome, crashes, lost, batch, locking, 
                                 retried, toSave >>

Resolved(self) == /\ pc[self] = "Resolved"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = None]
                             /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                  /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                  outcome, crashes, lost, stack, tx, rollback, 
                                  seen, view, backup, unread, trouble, batch, 
                                  locking, retried, blockers, toSave >>

ReadBackup(self) == /\ pc[self] = "ReadBackup"
                    /\ toSave' = [toSave EXCEPT ![self] = [i \in {j \in Batches[self][batch[self]] : rows[j].owner = self} |-> rows[i].val]]
                    /\ pc' = [pc EXCEPT ![self] = "SaveBackup"]
                    /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                    decided, outcome, crashes, lost, stack, tx, 
                                    rollback, seen, view, backup, unread, 
                                    trouble, batch, locking, retried, blockers >>

SaveBackup(self) == /\ pc[self] = "SaveBackup"
                    /\ \/ /\ SavesIfActive /\ DOMAIN toSave[self] # {} /\ MayCancel(self)
                          /\ cancels' = cancels + 1
                          /\ result' = [result EXCEPT ![self] = "cancelled"]
                          /\ pc' = [pc EXCEPT ![self] = "Fail"]
                          /\ UNCHANGED images
                       \/ /\ IF DOMAIN toSave[self] # {} /\ images[self][batch[self]] = None /\ (SavesIfActive => Exists(self) /\ txs[self].state = "Active")
                                THEN /\ images' = [images EXCEPT ![self][batch[self]] = toSave[self]]
                                ELSE /\ TRUE
                                     /\ UNCHANGED images
                          /\ pc' = [pc EXCEPT ![self] = "Check"]
                          /\ UNCHANGED <<cancels, result>>
                    /\ UNCHANGED << rows, txs, known, decided, outcome, 
                                    crashes, lost, stack, tx, rollback, seen, 
                                    view, backup, unread, trouble, batch, 
                                    locking, retried, blockers, toSave >>

Check(self) == /\ pc[self] = "Check"
               /\ IF ~Exists(self)
                     THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                          /\ pc' = [pc EXCEPT ![self] = "Revert"]
                          /\ UNCHANGED << known, stack, tx, rollback, seen, 
                                          view, backup, unread, trouble >>
                     ELSE /\ known' = [known EXCEPT ![self] = txs[self]]
                          /\ IF known'[self].state # "Active"
                                THEN /\ /\ rollback' = [rollback EXCEPT ![self] = ~Commits(known'[self].state)]
                                        /\ seen' = [seen EXCEPT ![self] = known'[self]]
                                        /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                                 pc        |->  "Finished",
                                                                                 view      |->  view[self],
                                                                                 backup    |->  backup[self],
                                                                                 unread    |->  unread[self],
                                                                                 trouble   |->  trouble[self],
                                                                                 tx        |->  tx[self],
                                                                                 rollback  |->  rollback[self],
                                                                                 seen      |->  seen[self] ] >>
                                                                             \o stack[self]]
                                        /\ tx' = [tx EXCEPT ![self] = self]
                                     /\ view' = [view EXCEPT ![self] = <<>>]
                                     /\ backup' = [backup EXCEPT ![self] = <<>>]
                                     /\ unread' = [unread EXCEPT ![self] = {}]
                                     /\ trouble' = [trouble EXCEPT ![self] = None]
                                     /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                ELSE /\ pc' = [pc EXCEPT ![self] = "Apply"]
                                     /\ UNCHANGED << stack, tx, rollback, seen, 
                                                     view, backup, unread, 
                                                     trouble >>
                          /\ UNCHANGED result
               /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                               crashes, lost, batch, locking, retried, 
                               blockers, toSave >>

Finished(self) == /\ pc[self] = "Finished"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = "rolledback"]
                             /\ pc' = [pc EXCEPT ![self] = "Revert"]
                  /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                  outcome, crashes, lost, stack, tx, rollback, 
                                  seen, view, backup, unread, trouble, batch, 
                                  locking, retried, blockers, toSave >>

Revert(self) == /\ pc[self] = "Revert"
                /\ IF \A i \in Batches[self][batch[self]] : rows[i].owner = self /\ ~rows[i].applied
                      THEN /\ rows' = [i \in Items |-> IF i \in Batches[self][batch[self]] THEN [rows[i] EXCEPT !.owner = None] ELSE rows[i]]
                      ELSE /\ TRUE
                           /\ rows' = rows
                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                /\ UNCHANGED << txs, images, cancels, known, result, decided, 
                                outcome, crashes, lost, stack, tx, rollback, 
                                seen, view, backup, unread, trouble, batch, 
                                locking, retried, blockers, toSave >>

Apply(self) == /\ pc[self] = "Apply"
               /\ \/ /\ MayCancel(self)
                     /\ cancels' = cancels + 1
                     /\ result' = [result EXCEPT ![self] = "cancelled"]
                     /\ pc' = [pc EXCEPT ![self] = "Fail"]
                     /\ UNCHANGED <<rows, stack, tx, rollback, seen, view, backup, unread, trouble, batch, toSave>>
                  \/ /\ IF \A i \in Batches[self][batch[self]] : rows[i].owner = self /\ ~rows[i].applied
                           THEN /\ rows' =       [i \in Items |->
                                           IF i \in Batches[self][batch[self]] THEN [rows[i] EXCEPT !.val = @ \cup {self}, !.applied = TRUE] ELSE rows[i]]
                                /\ toSave' = [toSave EXCEPT ![self] = <<>>]
                                /\ IF batch[self] < Len(Batches[self])
                                      THEN /\ batch' = [batch EXCEPT ![self] = batch[self] + 1]
                                           /\ pc' = [pc EXCEPT ![self] = "AddRequest"]
                                           /\ UNCHANGED << stack, tx, rollback, 
                                                           seen, view, backup, 
                                                           unread, trouble >>
                                      ELSE /\ /\ rollback' = [rollback EXCEPT ![self] = FALSE]
                                              /\ seen' = [seen EXCEPT ![self] = known[self]]
                                              /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                                       pc        |->  "Committed",
                                                                                       view      |->  view[self],
                                                                                       backup    |->  backup[self],
                                                                                       unread    |->  unread[self],
                                                                                       trouble   |->  trouble[self],
                                                                                       tx        |->  tx[self],
                                                                                       rollback  |->  rollback[self],
                                                                                       seen      |->  seen[self] ] >>
                                                                                   \o stack[self]]
                                              /\ tx' = [tx EXCEPT ![self] = self]
                                           /\ view' = [view EXCEPT ![self] = <<>>]
                                           /\ backup' = [backup EXCEPT ![self] = <<>>]
                                           /\ unread' = [unread EXCEPT ![self] = {}]
                                           /\ trouble' = [trouble EXCEPT ![self] = None]
                                           /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                           /\ batch' = batch
                                /\ UNCHANGED result
                           ELSE /\ result' = [result EXCEPT ![self] = "cancelled"]
                                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                /\ UNCHANGED << rows, stack, tx, rollback, 
                                                seen, view, backup, unread, 
                                                trouble, batch, toSave >>
                     /\ UNCHANGED cancels
               /\ UNCHANGED << txs, images, known, decided, outcome, crashes, 
                               lost, locking, retried, blockers >>

Committed(self) == /\ pc[self] = "Committed"
                   /\ IF result[self] = "ok"
                         THEN /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                              /\ pc' = [pc EXCEPT ![self] = "Done"]
                         ELSE /\ pc' = [pc EXCEPT ![self] = "Fail"]
                              /\ UNCHANGED outcome
                   /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                   decided, crashes, lost, stack, tx, rollback, 
                                   seen, view, backup, unread, trouble, batch, 
                                   locking, retried, blockers, toSave >>

Fail(self) == /\ pc[self] = "Fail"
              /\ IF self \in Quick
                    THEN /\ outcome' = [outcome EXCEPT ![self] = "threw"]
                         /\ pc' = [pc EXCEPT ![self] = "Done"]
                         /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                         backup, unread, trouble >>
                    ELSE /\ /\ rollback' = [rollback EXCEPT ![self] = TRUE]
                            /\ seen' = [seen EXCEPT ![self] = known[self]]
                            /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                     pc        |->  "Failed",
                                                                     view      |->  view[self],
                                                                     backup    |->  backup[self],
                                                                     unread    |->  unread[self],
                                                                     trouble   |->  trouble[self],
                                                                     tx        |->  tx[self],
                                                                     rollback  |->  rollback[self],
                                                                     seen      |->  seen[self] ] >>
                                                                 \o stack[self]]
                            /\ tx' = [tx EXCEPT ![self] = self]
                         /\ view' = [view EXCEPT ![self] = <<>>]
                         /\ backup' = [backup EXCEPT ![self] = <<>>]
                         /\ unread' = [unread EXCEPT ![self] = {}]
                         /\ trouble' = [trouble EXCEPT ![self] = None]
                         /\ pc' = [pc EXCEPT ![self] = "Decide"]
                         /\ UNCHANGED outcome
              /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                              decided, crashes, lost, batch, locking, retried, 
                              blockers, toSave >>

Failed(self) == /\ pc[self] = "Failed"
                /\ outcome' = [outcome EXCEPT ![self] = IF result[self] = "committed" /\ ReportsCommit THEN "ok" ELSE "threw"]
                /\ pc' = [pc EXCEPT ![self] = "Done"]
                /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                decided, crashes, lost, stack, tx, rollback, 
                                seen, view, backup, unread, trouble, batch, 
                                locking, retried, blockers, toSave >>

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
                                           backup, unread, trouble >>
                      ELSE /\ /\ rollback' = [rollback EXCEPT ![self] = txs[x].state # "Committing"]
                              /\ seen' = [seen EXCEPT ![self] = txs[x]]
                              /\ stack' = [stack EXCEPT ![self] = << [ procedure |->  "Complete",
                                                                       pc        |->  "Look",
                                                                       view      |->  view[self],
                                                                       backup    |->  backup[self],
                                                                       unread    |->  unread[self],
                                                                       trouble   |->  trouble[self],
                                                                       tx        |->  tx[self],
                                                                       rollback  |->  rollback[self],
                                                                       seen      |->  seen[self] ] >>
                                                                   \o stack[self]]
                              /\ tx' = [tx EXCEPT ![self] = x]
                           /\ view' = [view EXCEPT ![self] = <<>>]
                           /\ backup' = [backup EXCEPT ![self] = <<>>]
                           /\ unread' = [unread EXCEPT ![self] = {}]
                           /\ trouble' = [trouble EXCEPT ![self] = None]
                           /\ pc' = [pc EXCEPT ![self] = "Decide"]
                           /\ txs' = txs
              /\ UNCHANGED << rows, images, cancels, known, result, decided, 
                              outcome, crashes, lost, batch, locking, retried, 
                              blockers, toSave >>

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
                 unread, trouble, known, batch, locking, retried, blockers, toSave>>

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

\* Nothing looks for the backups of a transaction that is finished, so none can be left
NoBackupsLeft == \A t \in Clients : ~Exists(t) \/ Final(txs[t].state) => \A r \in DOMAIN images[t] : images[t][r] = None

\* A call says it succeeded if it committed, and only then
CallersAreToldTheTruth == \A c \in Clients : outcome[c] # None => (outcome[c] = "ok" <=> c \in decided)

\* Every call ends
CallsEnd == \A c \in Clients : <>(pc[c] = "Done")

\* No item stays locked, even if whoever locked it has crashed. This needs housekeeping, or
\* another write to the item.
LocksEnd == \A i \in Items : []<>(rows[i].owner = None)

Symmetry == Permutations(Housekeepers)
=============================================================================
