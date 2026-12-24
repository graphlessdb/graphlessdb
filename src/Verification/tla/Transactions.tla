---------------------------- MODULE Transactions ----------------------------
(* Clients writing to the same items at once, as AmazonDynamoDBWithTransactions
   does it, with housekeeping, crashes and requests that DynamoDB cancels because
   the items are busy. Each label is one request to DynamoDB, in the order in which
   the C# makes them, so TLC searches every way in which they can interleave.

   Transactions.dfy proves that a design like this is all or nothing for any number
   of transactions. This adds what that leaves out: what each caller is told, and
   whether every call ends.

   An item's value is the set of transactions whose writes it shows, or None if it does not exist. An update adds to the
   set, and creates the item if it is missing. A put replaces the set. *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
  Clients,         \* each makes one call to TransactWriteItemsAsync, or TransactGetItemsAsync if it only has gets
  Batches,         \* the items in each client's call, in batches
  Ops,             \* what each client does to each item: "Update", "Put", "Delete", "Get" or "Check"
  Missing,         \* the items that do not exist at the start
  Readers,         \* each reads committed values, without locks
  Reads,           \* the items that each reader reads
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
Items == UNION ({ItemsOf(t) : t \in Clients} \cup {Reads[r] : r \in Readers})
\* While it is locked, an item that did not exist has a transient row, with only its key
Free(val) == [val |-> val, owner |-> None, applied |-> FALSE, transient |-> FALSE]
IsRead(op) == op \in {"Get", "Check"}
IsReading(c) == \A i \in ItemsOf(c) : Ops[c][i] = "Get"
After(op, val, t) ==
  CASE op = "Update" -> (IF val = None THEN {} ELSE val) \cup {t}
    [] op = "Put" -> {t}
    [] op = "Delete" -> None
    [] OTHER -> val
\* The committed values once this transaction has committed
Commit(t, vals) == [i \in Items |-> IF i \in ItemsOf(t) THEN After(Ops[t][i], vals[i], t) ELSE vals[i]]

\* GuardedRelease in LockDecision.dfy: how a transaction releases an item, going by the row as it was read
Release(op, isRollback, row) ==
  IF row.transient /\ (IsRead(op) \/ isRollback) THEN "DeleteTransient"
  ELSE IF op = "Delete" /\ ~isRollback THEN "Delete"
  ELSE IF isRollback /\ ~IsRead(op) /\ row.applied THEN "Restore"
  ELSE IF isRollback /\ ~row.applied THEN "UnlockUnapplied"
  ELSE "Unlock"
\* The condition on that write, and what it leaves
CanRelease(release, row, t) ==
  /\ row.owner = t
  /\ release = "DeleteTransient" => row.transient
  /\ release = "UnlockUnapplied" => ~row.applied
Released(release, row, image) ==
  Free(IF release \in {"DeleteTransient", "Delete"} THEN None ELSE IF release = "Restore" THEN image ELSE row.val)

\* CommittedRead in ReadDecision.dfy: what a reader makes of a row, given what it knows of the transaction that locked it
Decision(row, op, holder) ==
  IF row.owner = None THEN "Item"
  ELSE CASE holder \in {"Missing", "CommittedSinceRead"} -> "ReadAgain"
         [] holder = "CommittedBeforeRead" -> IF op = "Delete" \/ (row.transient /\ ~row.applied) THEN "Nothing" ELSE "Item"
         [] OTHER -> IF row.transient THEN "Nothing" ELSE IF row.applied THEN "Image" ELSE "Item"
Commits(state) == state \in {"Committing", "Committed"}
Final(state) == state \in {"Committed", "RolledBack"}

Sees(saw, holders, i) == IF saw[i].owner = None THEN "Item" ELSE Decision(saw[i], Ops[saw[i].owner][i], holders[saw[i].owner])
Has(image, i) == image # None /\ i \in DOMAIN image

\* Whether an item can be created or deleted during a run
ComesAndGoes(i) == i \in Missing \/ \E c \in Clients : i \in ItemsOf(c) /\ Ops[c][i] = "Delete"

(* --algorithm Transactions
variables
  rows = [i \in Items |-> Free(IF i \in Missing THEN None ELSE {})],
  txs = [t \in Clients |-> None],                                  \* None if there is no row
  images = [t \in Clients |-> [r \in DOMAIN Batches[t] |-> None]],
  cancels = 0,
  known = [c \in Clients |-> None],                                \* what each client last saw of its own transaction
  result = [p \in Clients \cup Housekeepers |-> None],              \* how the latest call ended
  \* These are not in the C#. They record what happened.
  decided = {},                                                    \* transactions that have committed
  outcome = [c \in Clients |-> None],                              \* what the caller was told
  committed = [i \in Items |-> IF i \in Missing THEN None ELSE {}], \* the values as of the last transaction to commit
  got = [c \in Clients |-> <<>>],                                  \* what a client that reads was given
  wrongReads = {},                                                 \* those that committed with values that were not
  answer = [r \in Readers |-> None],                               \* what a reader was given
  crashes = 0,
  lost = 0;

define
  Exists(t) == txs[t] # None
  \* DynamoDB only cancels a request for being busy if something else is running
  MayCancel(p) == cancels < MaxCancels /\ \E q \in (Clients \cup Housekeepers \cup Readers) \ {p} : pc[q] \notin {"Done", "Look"}
  Image(t, i) ==
    LET saved == {r \in DOMAIN Batches[t] : images[t][r] # None /\ i \in DOMAIN images[t][r]}
    IN IF saved = {} THEN None ELSE images[t][CHOOSE r \in saved : TRUE][i]
  BatchOf(t, i) == CHOOSE r \in DOMAIN Batches[t] : i \in Batches[t][r]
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
      if ~rollback then
        decided := decided \cup {tx};
        committed := Commit(tx, committed);
        if \E i \in DOMAIN got[tx] : got[tx][i] # committed[i] then wrongReads := wrongReads \cup {tx}; end if;
      end if;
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
        if \A i \in released : CanRelease(Release(Ops[tx][i], ~Commits(seen.state), view[i]), rows[i], tx) then
          rows := [i \in Items |->
            IF i \in released THEN Released(Release(Ops[tx][i], ~Commits(seen.state), view[i]), rows[i], backup[i]) ELSE rows[i]];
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
    either
      await MayCancel(self);
      cancels := cancels + 1;
    or
      \* It guesses whether each item exists, then goes by what it found, and both can be out of date
      await self \notin Quick /\ \E i \in Batches[self][batch] : ComesAndGoes(i);
    end either;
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
          rows := [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.val = After(Ops[self][i], @, self)] ELSE rows[i]];
          decided := decided \cup {self};
          committed := Commit(self, committed);
          outcome[self] := "ok";
          goto Done;
        else
          rows := [i \in Items |-> 
            IF i \in wanted /\ rows[i].owner = None THEN [rows[i] EXCEPT !.owner = self, !.transient = rows[i].val = None] ELSE rows[i]];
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
  toSave := [i \in {j \in Batches[self][batch] :
               ~IsRead(Ops[self][j]) /\ rows[j].owner = self /\ ~rows[j].applied /\ ~rows[j].transient} |-> rows[i].val];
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
    rows := [i \in Items |-> IF i \in Batches[self][batch] THEN Free(rows[i].val) ELSE rows[i]];
  end if;
  goto Fail;
Apply:
  either
    await MayCancel(self);
    cancels := cancels + 1;
    result[self] := "cancelled";
    goto Fail;
  or
    \* Items are deleted when they are released, and nothing is done to them until then
    if IsReading(self) \/ \A i \in Batches[self][batch] : Ops[self][i] = "Delete" \/ (rows[i].owner = self /\ ~rows[i].applied) then
      if IsReading(self) then
        got[self] := [i \in DOMAIN got[self] \cup Batches[self][batch] |-> IF i \in Batches[self][batch] THEN rows[i].val ELSE got[self][i]];
      end if;
      rows := [i \in Items |->
        IF i \in Batches[self][batch] /\ Ops[self][i] \in {"Update", "Put"}
        THEN [rows[i] EXCEPT !.val = After(Ops[self][i], @, self), !.applied = TRUE] ELSE rows[i]];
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

\* CommittedIsolatedGetItemService
fair process Reader \in Readers
variables
  sure = {},                                         \* transactions known to have committed before the items were read
  saw = <<>>, asking = {}, holders = <<>>, fetching = {}, fetched = <<>>,
  was = <<>>;                                        \* not in the C#: the committed values when the items were read
begin
Read:
  either
    await Cardinality(Reads[self]) > 1 /\ MayCancel(self);
    cancels := cancels + 1;
    goto Done; \* it throws
  or
    saw := [i \in Reads[self] |-> rows[i]];
    was := [i \in Reads[self] |-> committed[i]];
    asking := {rows[i].owner : i \in Reads[self]} \ ({None} \cup sure);
    holders := [t \in sure |-> "CommittedBeforeRead"];
    fetched := <<>>;
  end either;
LookUp:
  while asking # {} do
    with x \in asking do
      holders := holders @@ (x :> IF ~Exists(x) THEN "Missing" ELSE IF Commits(txs[x].state) THEN "CommittedSinceRead" ELSE "Uncommitted");
      asking := asking \ {x};
    end with;
  end while;
  fetching := {<<saw[i].owner, BatchOf(saw[i].owner, i)>> : i \in {j \in Reads[self] : Sees(saw, holders, j) = "Image"}};
Fetch:
  while fetching # {} do
    with x \in fetching do
      fetched := fetched @@ (x :> images[x[1]][x[2]]);
      fetching := fetching \ {x};
    end with;
  end while;
  if \E i \in Reads[self] : Sees(saw, holders, i) = "ReadAgain" \/ (Sees(saw, holders, i) = "Image" /\ ~Has(fetched[<<saw[i].owner, BatchOf(saw[i].owner, i)>>], i)) then
    sure := {x \in DOMAIN holders : holders[x] \in {"CommittedBeforeRead", "CommittedSinceRead"}};
    goto Read;
  else
    answer[self] := [i \in Reads[self] |->
      CASE Sees(saw, holders, i) = "Item" -> saw[i].val
        [] Sees(saw, holders, i) = "Nothing" -> None
        [] OTHER -> fetched[<<saw[i].owner, BatchOf(saw[i].owner, i)>>][i]];
  end if;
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
          committed, got, wrongReads, answer, crashes, lost, stack

(* define statement *)
Exists(t) == txs[t] # None

MayCancel(p) == cancels < MaxCancels /\ \E q \in (Clients \cup Housekeepers \cup Readers) \ {p} : pc[q] \notin {"Done", "Look"}
Image(t, i) ==
  LET saved == {r \in DOMAIN Batches[t] : images[t][r] # None /\ i \in DOMAIN images[t][r]}
  IN IF saved = {} THEN None ELSE images[t][CHOOSE r \in saved : TRUE][i]
BatchOf(t, i) == CHOOSE r \in DOMAIN Batches[t] : i \in Batches[t][r]

Result(state, rollback) ==
  IF Commits(state) = ~rollback THEN "ok" ELSE IF rollback THEN "committed" ELSE "rolledback"

VARIABLES tx, rollback, seen, view, backup, unread, trouble, batch, locking, 
          retried, blockers, toSave, sure, saw, asking, holders, fetching, 
          fetched, was

vars == << pc, rows, txs, images, cancels, known, result, decided, outcome, 
           committed, got, wrongReads, answer, crashes, lost, stack, tx, 
           rollback, seen, view, backup, unread, trouble, batch, locking, 
           retried, blockers, toSave, sure, saw, asking, holders, fetching, 
           fetched, was >>

ProcSet == (Clients) \cup (Readers) \cup (Housekeepers)

Init == (* Global variables *)
        /\ rows = [i \in Items |-> Free(IF i \in Missing THEN None ELSE {})]
        /\ txs = [t \in Clients |-> None]
        /\ images = [t \in Clients |-> [r \in DOMAIN Batches[t] |-> None]]
        /\ cancels = 0
        /\ known = [c \in Clients |-> None]
        /\ result = [p \in Clients \cup Housekeepers |-> None]
        /\ decided = {}
        /\ outcome = [c \in Clients |-> None]
        /\ committed = [i \in Items |-> IF i \in Missing THEN None ELSE {}]
        /\ got = [c \in Clients |-> <<>>]
        /\ wrongReads = {}
        /\ answer = [r \in Readers |-> None]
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
        (* Process Reader *)
        /\ sure = [self \in Readers |-> {}]
        /\ saw = [self \in Readers |-> <<>>]
        /\ asking = [self \in Readers |-> {}]
        /\ holders = [self \in Readers |-> <<>>]
        /\ fetching = [self \in Readers |-> {}]
        /\ fetched = [self \in Readers |-> <<>>]
        /\ was = [self \in Readers |-> <<>>]
        /\ stack = [self \in ProcSet |-> << >>]
        /\ pc = [self \in ProcSet |-> CASE self \in Clients -> "Begin"
                                        [] self \in Readers -> "Read"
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
                                                      committed, wrongReads, 
                                                      lost >>
                                 ELSE /\ IF txs[tx[self]].version = seen[self].version
                                            THEN /\ IF ~rollback[self]
                                                       THEN /\ decided' = (decided \cup {tx[self]})
                                                            /\ committed' = Commit(tx[self], committed)
                                                            /\ IF \E i \in DOMAIN got[tx[self]] : got[tx[self]][i] # committed'[i]
                                                                  THEN /\ wrongReads' = (wrongReads \cup {tx[self]})
                                                                  ELSE /\ TRUE
                                                                       /\ UNCHANGED wrongReads
                                                       ELSE /\ TRUE
                                                            /\ UNCHANGED << decided, 
                                                                            committed, 
                                                                            wrongReads >>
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
                                                                 committed, 
                                                                 wrongReads, 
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
                           /\ UNCHANGED << txs, known, decided, committed, 
                                           wrongReads, lost >>
                /\ UNCHANGED << rows, images, cancels, outcome, got, answer, 
                                crashes, batch, locking, retried, blockers, 
                                toSave, sure, saw, asking, holders, fetching, 
                                fetched, was >>

ReadImages(self) == /\ pc[self] = "ReadImages"
                    /\ backup' = [backup EXCEPT ![self] = [i \in ItemsOf(tx[self]) |-> Image(tx[self], i)]]
                    /\ unread' = [unread EXCEPT ![self] = ItemsOf(tx[self])]
                    /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                    /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                    decided, outcome, committed, got, 
                                    wrongReads, answer, crashes, lost, stack, 
                                    tx, rollback, seen, view, trouble, batch, 
                                    locking, retried, blockers, toSave, sure, 
                                    saw, asking, holders, fetching, fetched, 
                                    was >>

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
                                   committed, got, wrongReads, answer, crashes, 
                                   lost, batch, locking, retried, blockers, 
                                   toSave, sure, saw, asking, holders, 
                                   fetching, fetched, was >>

ReleaseItems(self) == /\ pc[self] = "ReleaseItems"
                      /\ IF DOMAIN view[self] # {}
                            THEN /\ \E released \in (SUBSET DOMAIN view[self]) \ {{}}:
                                      /\ \/ /\ MayCancel(self)
                                            /\ cancels' = cancels + 1
                                            /\ trouble' = [trouble EXCEPT ![self] = "busy"]
                                            /\ rows' = rows
                                         \/ /\ IF \A i \in released : CanRelease(Release(Ops[tx[self]][i], ~Commits(seen[self].state), view[self][i]), rows[i], tx[self])
                                                  THEN /\ rows' =       [i \in Items |->
                                                                  IF i \in released THEN Released(Release(Ops[tx[self]][i], ~Commits(seen[self].state), view[self][i]), rows[i], backup[self][i]) ELSE rows[i]]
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
                                      committed, got, wrongReads, answer, 
                                      crashes, lost, batch, locking, retried, 
                                      blockers, toSave, sure, saw, asking, 
                                      holders, fetching, fetched, was >>

DeleteImages(self) == /\ pc[self] = "DeleteImages"
                      /\ IF \E r \in DOMAIN images[tx[self]] : images[tx[self]][r] # None
                            THEN /\ \E r \in {n \in DOMAIN images[tx[self]] : images[tx[self]][n] # None}:
                                      images' = [images EXCEPT ![tx[self]][r] = None]
                                 /\ pc' = [pc EXCEPT ![self] = "DeleteImages"]
                            ELSE /\ pc' = [pc EXCEPT ![self] = "Finalise"]
                                 /\ UNCHANGED images
                      /\ UNCHANGED << rows, txs, cancels, known, result, 
                                      decided, outcome, committed, got, 
                                      wrongReads, answer, crashes, lost, stack, 
                                      tx, rollback, seen, view, backup, unread, 
                                      trouble, batch, locking, retried, 
                                      blockers, toSave, sure, saw, asking, 
                                      holders, fetching, fetched, was >>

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
                                  committed, got, wrongReads, answer, crashes, 
                                  lost, batch, locking, retried, blockers, 
                                  toSave, sure, saw, asking, holders, fetching, 
                                  fetched, was >>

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
                               committed, got, wrongReads, answer, crashes, 
                               lost, stack, tx, rollback, seen, view, backup, 
                               unread, trouble, batch, locking, retried, 
                               blockers, toSave, sure, saw, asking, holders, 
                               fetching, fetched, was >>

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
                                    committed, got, wrongReads, answer, 
                                    crashes, lost, stack, tx, rollback, seen, 
                                    view, backup, unread, trouble, batch, 
                                    blockers, toSave, sure, saw, asking, 
                                    holders, fetching, fetched, was >>

Acquire(self) == /\ pc[self] = "Acquire"
                 /\ \/ /\ \/ /\ MayCancel(self)
                             /\ cancels' = cancels + 1
                          \/ /\ self \notin Quick /\ \E i \in Batches[self][batch[self]] : ComesAndGoes(i)
                             /\ UNCHANGED cancels
                       /\ IF retried[self] \/ self \in Quick
                             THEN /\ result' = [result EXCEPT ![self] = "conflicted"]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << locking, retried >>
                             ELSE /\ retried' = [retried EXCEPT ![self] = TRUE]
                                  /\ locking' = [locking EXCEPT ![self] = Batches[self][batch[self]]]
                                  /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                  /\ UNCHANGED result
                       /\ UNCHANGED <<rows, known, decided, outcome, committed, blockers>>
                    \/ /\ IF self \notin Quick /\ (~Exists(self) \/ txs[self].state # "Active")
                             THEN /\ IF Exists(self)
                                        THEN /\ known' = [known EXCEPT ![self] = txs[self]]
                                        ELSE /\ TRUE
                                             /\ known' = known
                                  /\ result' = [result EXCEPT ![self] = IF Exists(self) THEN "rolledback" ELSE "notfound"]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << rows, decided, outcome, 
                                                  committed, locking, retried, 
                                                  blockers >>
                             ELSE /\ \E wanted \in IF self \in Quick THEN {Batches[self][batch[self]]} ELSE (SUBSET locking[self]) \ {{}}:
                                       IF \A i \in wanted : rows[i].owner \in {None, self}
                                          THEN /\ IF self \in Quick
                                                     THEN /\ rows' = [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.val = After(Ops[self][i], @, self)] ELSE rows[i]]
                                                          /\ decided' = (decided \cup {self})
                                                          /\ committed' = Commit(self, committed)
                                                          /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                                                          /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                          /\ UNCHANGED locking
                                                     ELSE /\ rows' =       [i \in Items |->
                                                                     IF i \in wanted /\ rows[i].owner = None THEN [rows[i] EXCEPT !.owner = self, !.transient = rows[i].val = None] ELSE rows[i]]
                                                          /\ locking' = [locking EXCEPT ![self] = locking[self] \ wanted]
                                                          /\ IF locking'[self] = {}
                                                                THEN /\ pc' = [pc EXCEPT ![self] = "ReadBackup"]
                                                                ELSE /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                                          /\ UNCHANGED << decided, 
                                                                          outcome, 
                                                                          committed >>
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
                                                               outcome, 
                                                               committed >>
                                  /\ known' = known
                       /\ UNCHANGED cancels
                 /\ UNCHANGED << txs, images, got, wrongReads, answer, crashes, 
                                 lost, stack, tx, rollback, seen, view, backup, 
                                 unread, trouble, batch, toSave, sure, saw, 
                                 asking, holders, fetching, fetched, was >>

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
                                 outcome, committed, got, wrongReads, answer, 
                                 crashes, lost, batch, locking, retried, 
                                 toSave, sure, saw, asking, holders, fetching, 
                                 fetched, was >>

Resolved(self) == /\ pc[self] = "Resolved"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = None]
                             /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                  /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                  outcome, committed, got, wrongReads, answer, 
                                  crashes, lost, stack, tx, rollback, seen, 
                                  view, backup, unread, trouble, batch, 
                                  locking, retried, blockers, toSave, sure, 
                                  saw, asking, holders, fetching, fetched, was >>

ReadBackup(self) == /\ pc[self] = "ReadBackup"
                    /\ toSave' = [toSave EXCEPT ![self] = [i \in {j \in Batches[self][batch[self]] :
                                                             ~IsRead(Ops[self][j]) /\ rows[j].owner = self /\ ~rows[j].applied /\ ~rows[j].transient} |-> rows[i].val]]
                    /\ pc' = [pc EXCEPT ![self] = "SaveBackup"]
                    /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                    decided, outcome, committed, got, 
                                    wrongReads, answer, crashes, lost, stack, 
                                    tx, rollback, seen, view, backup, unread, 
                                    trouble, batch, locking, retried, blockers, 
                                    sure, saw, asking, holders, fetching, 
                                    fetched, was >>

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
                                    committed, got, wrongReads, answer, 
                                    crashes, lost, stack, tx, rollback, seen, 
                                    view, backup, unread, trouble, batch, 
                                    locking, retried, blockers, toSave, sure, 
                                    saw, asking, holders, fetching, fetched, 
                                    was >>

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
                               committed, got, wrongReads, answer, crashes, 
                               lost, batch, locking, retried, blockers, toSave, 
                               sure, saw, asking, holders, fetching, fetched, 
                               was >>

Finished(self) == /\ pc[self] = "Finished"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = "rolledback"]
                             /\ pc' = [pc EXCEPT ![self] = "Revert"]
                  /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                  outcome, committed, got, wrongReads, answer, 
                                  crashes, lost, stack, tx, rollback, seen, 
                                  view, backup, unread, trouble, batch, 
                                  locking, retried, blockers, toSave, sure, 
                                  saw, asking, holders, fetching, fetched, was >>

Revert(self) == /\ pc[self] = "Revert"
                /\ IF \A i \in Batches[self][batch[self]] : rows[i].owner = self /\ ~rows[i].applied
                      THEN /\ rows' = [i \in Items |-> IF i \in Batches[self][batch[self]] THEN Free(rows[i].val) ELSE rows[i]]
                      ELSE /\ TRUE
                           /\ rows' = rows
                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                /\ UNCHANGED << txs, images, cancels, known, result, decided, 
                                outcome, committed, got, wrongReads, answer, 
                                crashes, lost, stack, tx, rollback, seen, view, 
                                backup, unread, trouble, batch, locking, 
                                retried, blockers, toSave, sure, saw, asking, 
                                holders, fetching, fetched, was >>

Apply(self) == /\ pc[self] = "Apply"
               /\ \/ /\ MayCancel(self)
                     /\ cancels' = cancels + 1
                     /\ result' = [result EXCEPT ![self] = "cancelled"]
                     /\ pc' = [pc EXCEPT ![self] = "Fail"]
                     /\ UNCHANGED <<rows, got, stack, tx, rollback, seen, view, backup, unread, trouble, batch, toSave>>
                  \/ /\ IF IsReading(self) \/ \A i \in Batches[self][batch[self]] : Ops[self][i] = "Delete" \/ (rows[i].owner = self /\ ~rows[i].applied)
                           THEN /\ IF IsReading(self)
                                      THEN /\ got' = [got EXCEPT ![self] = [i \in DOMAIN got[self] \cup Batches[self][batch[self]] |-> IF i \in Batches[self][batch[self]] THEN rows[i].val ELSE got[self][i]]]
                                      ELSE /\ TRUE
                                           /\ got' = got
                                /\ rows' =       [i \in Items |->
                                           IF i \in Batches[self][batch[self]] /\ Ops[self][i] \in {"Update", "Put"}
                                           THEN [rows[i] EXCEPT !.val = After(Ops[self][i], @, self), !.applied = TRUE] ELSE rows[i]]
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
                                /\ UNCHANGED << rows, got, stack, tx, rollback, 
                                                seen, view, backup, unread, 
                                                trouble, batch, toSave >>
                     /\ UNCHANGED cancels
               /\ UNCHANGED << txs, images, known, decided, outcome, committed, 
                               wrongReads, answer, crashes, lost, locking, 
                               retried, blockers, sure, saw, asking, holders, 
                               fetching, fetched, was >>

Committed(self) == /\ pc[self] = "Committed"
                   /\ IF result[self] = "ok"
                         THEN /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                              /\ pc' = [pc EXCEPT ![self] = "Done"]
                         ELSE /\ pc' = [pc EXCEPT ![self] = "Fail"]
                              /\ UNCHANGED outcome
                   /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                   decided, committed, got, wrongReads, answer, 
                                   crashes, lost, stack, tx, rollback, seen, 
                                   view, backup, unread, trouble, batch, 
                                   locking, retried, blockers, toSave, sure, 
                                   saw, asking, holders, fetching, fetched, 
                                   was >>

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
                              decided, committed, got, wrongReads, answer, 
                              crashes, lost, batch, locking, retried, blockers, 
                              toSave, sure, saw, asking, holders, fetching, 
                              fetched, was >>

Failed(self) == /\ pc[self] = "Failed"
                /\ outcome' = [outcome EXCEPT ![self] = IF result[self] = "committed" /\ ReportsCommit THEN "ok" ELSE "threw"]
                /\ pc' = [pc EXCEPT ![self] = "Done"]
                /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                decided, committed, got, wrongReads, answer, 
                                crashes, lost, stack, tx, rollback, seen, view, 
                                backup, unread, trouble, batch, locking, 
                                retried, blockers, toSave, sure, saw, asking, 
                                holders, fetching, fetched, was >>

Client(self) == Begin(self) \/ AddRequest(self) \/ Acquire(self)
                   \/ Resolve(self) \/ Resolved(self) \/ ReadBackup(self)
                   \/ SaveBackup(self) \/ Check(self) \/ Finished(self)
                   \/ Revert(self) \/ Apply(self) \/ Committed(self)
                   \/ Fail(self) \/ Failed(self)

Read(self) == /\ pc[self] = "Read"
              /\ \/ /\ Cardinality(Reads[self]) > 1 /\ MayCancel(self)
                    /\ cancels' = cancels + 1
                    /\ pc' = [pc EXCEPT ![self] = "Done"]
                    /\ UNCHANGED <<saw, asking, holders, fetched, was>>
                 \/ /\ saw' = [saw EXCEPT ![self] = [i \in Reads[self] |-> rows[i]]]
                    /\ was' = [was EXCEPT ![self] = [i \in Reads[self] |-> committed[i]]]
                    /\ asking' = [asking EXCEPT ![self] = {rows[i].owner : i \in Reads[self]} \ ({None} \cup sure[self])]
                    /\ holders' = [holders EXCEPT ![self] = [t \in sure[self] |-> "CommittedBeforeRead"]]
                    /\ fetched' = [fetched EXCEPT ![self] = <<>>]
                    /\ pc' = [pc EXCEPT ![self] = "LookUp"]
                    /\ UNCHANGED cancels
              /\ UNCHANGED << rows, txs, images, known, result, decided, 
                              outcome, committed, got, wrongReads, answer, 
                              crashes, lost, stack, tx, rollback, seen, view, 
                              backup, unread, trouble, batch, locking, retried, 
                              blockers, toSave, sure, fetching >>

LookUp(self) == /\ pc[self] = "LookUp"
                /\ IF asking[self] # {}
                      THEN /\ \E x \in asking[self]:
                                /\ holders' = [holders EXCEPT ![self] = holders[self] @@ (x :> IF ~Exists(x) THEN "Missing" ELSE IF Commits(txs[x].state) THEN "CommittedSinceRead" ELSE "Uncommitted")]
                                /\ asking' = [asking EXCEPT ![self] = asking[self] \ {x}]
                           /\ pc' = [pc EXCEPT ![self] = "LookUp"]
                           /\ UNCHANGED fetching
                      ELSE /\ fetching' = [fetching EXCEPT ![self] = {<<saw[self][i].owner, BatchOf(saw[self][i].owner, i)>> : i \in {j \in Reads[self] : Sees(saw[self], holders[self], j) = "Image"}}]
                           /\ pc' = [pc EXCEPT ![self] = "Fetch"]
                           /\ UNCHANGED << asking, holders >>
                /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                decided, outcome, committed, got, wrongReads, 
                                answer, crashes, lost, stack, tx, rollback, 
                                seen, view, backup, unread, trouble, batch, 
                                locking, retried, blockers, toSave, sure, saw, 
                                fetched, was >>

Fetch(self) == /\ pc[self] = "Fetch"
               /\ IF fetching[self] # {}
                     THEN /\ \E x \in fetching[self]:
                               /\ fetched' = [fetched EXCEPT ![self] = fetched[self] @@ (x :> images[x[1]][x[2]])]
                               /\ fetching' = [fetching EXCEPT ![self] = fetching[self] \ {x}]
                          /\ pc' = [pc EXCEPT ![self] = "Fetch"]
                          /\ UNCHANGED << answer, sure >>
                     ELSE /\ IF \E i \in Reads[self] : Sees(saw[self], holders[self], i) = "ReadAgain" \/ (Sees(saw[self], holders[self], i) = "Image" /\ ~Has(fetched[self][<<saw[self][i].owner, BatchOf(saw[self][i].owner, i)>>], i))
                                THEN /\ sure' = [sure EXCEPT ![self] = {x \in DOMAIN holders[self] : holders[self][x] \in {"CommittedBeforeRead", "CommittedSinceRead"}}]
                                     /\ pc' = [pc EXCEPT ![self] = "Read"]
                                     /\ UNCHANGED answer
                                ELSE /\ answer' = [answer EXCEPT ![self] =               [i \in Reads[self] |->
                                                                           CASE Sees(saw[self], holders[self], i) = "Item" -> saw[self][i].val
                                                                             [] Sees(saw[self], holders[self], i) = "Nothing" -> None
                                                                             [] OTHER -> fetched[self][<<saw[self][i].owner, BatchOf(saw[self][i].owner, i)>>][i]]]
                                     /\ pc' = [pc EXCEPT ![self] = "Done"]
                                     /\ sure' = sure
                          /\ UNCHANGED << fetching, fetched >>
               /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                               decided, outcome, committed, got, wrongReads, 
                               crashes, lost, stack, tx, rollback, seen, view, 
                               backup, unread, trouble, batch, locking, 
                               retried, blockers, toSave, saw, asking, holders, 
                               was >>

Reader(self) == Read(self) \/ LookUp(self) \/ Fetch(self)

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
                              outcome, committed, got, wrongReads, answer, 
                              crashes, lost, batch, locking, retried, blockers, 
                              toSave, sure, saw, asking, holders, fetching, 
                              fetched, was >>

Housekeeper(self) == Look(self)

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == (\E self \in ProcSet: Complete(self))
           \/ (\E self \in Clients: Client(self))
           \/ (\E self \in Readers: Reader(self))
           \/ (\E self \in Housekeepers: Housekeeper(self))
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ \A self \in Clients : WF_vars(Client(self)) /\ WF_vars(Complete(self))
        /\ \A self \in Readers : WF_vars(Reader(self))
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
                 unread, trouble, known, batch, locking, retried, blockers, toSave, committed, got, wrongReads, answer,
                 sure, saw, asking, holders, fetching, fetched, was>>

NextOrCrash == Next \/ \E c \in Clients : Crash(c)
Clean == \A i \in Items : rows[i].owner = None

\* Procedure calls are part of the process that makes them
Fairness ==
  /\ \A p \in Clients \cup Housekeepers : WF_vars(Complete(p))
  /\ \A c \in Clients : WF_vars(Client(c))
  /\ \A r \in Readers : WF_vars(Reader(r))
  /\ \A h \in Housekeepers : WF_vars(Housekeeper(h))
FairSpec == Init /\ [][NextOrCrash]_vars /\ Fairness

(* What it means to be correct *)

\* An item holds its committed value, or the way back to it if it is locked by a transaction that has not committed
ItemsAreRight ==
  \A i \in Items :
    LET row == rows[i] IN
    IF row.owner = None THEN row = Free(committed[i])
    ELSE IF row.owner \in decided THEN Ops[row.owner][i] = "Delete" \/ row.val = committed[i]
    ELSE IF ~row.applied THEN row.val = committed[i]
    ELSE committed[i] = IF row.transient THEN None ELSE Image(row.owner, i)

\* If a transaction has committed, then every lock it still has is on an item that it has written, or did not need to
AllOrNothing == \A i \in Items : rows[i].owner \in decided /\ Ops[rows[i].owner][i] \in {"Update", "Put"} => rows[i].applied

\* A read in a transaction gives the values as they are when it commits, and any other those at the instant it reads them
ReadsAreRight == wrongReads = {} /\ \A r \in Readers : answer[r] # None => answer[r] = was[r]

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
