---------------------------- MODULE Transactions ----------------------------
(* Clients writing to the same items at once, as AmazonDynamoDBWithTransactions
   does it, with housekeeping, crashes and requests that DynamoDB cancels because
   the items are busy. Each label is one request to DynamoDB, in the order in which
   the C# makes them, so TLC searches every way in which they can interleave.

   Transactions.dfy proves that a design like this is all or nothing for any number
   of transactions. This adds what that leaves out: what each caller is told, and
   whether every call ends.

   A transaction is made of requests, and its row says how many. Whoever commits it has to have done them all, so a client that
   carries on after an error, or another process that commits it, does those that may not have been done.

   An item's value is the set of transactions whose writes it shows, or None if it does not exist. An update adds to the
   set, and creates the item if it is missing. A put replaces the set. *)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
  Clients,         \* each makes one call to TransactWriteItemsAsync or TransactGetItemsAsync, or makes a transaction's requests itself
  Batches,         \* the items in each request of each client's transaction
  Ops,             \* what each request does to each of its items: "Update", "Put", "Delete", "Get" or "Check"
  Missing,         \* the items that do not exist at the start
  Readers,         \* each reads without locks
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

(* These are what is usual. The scenarios for something else replace them. *)

\* Whose transaction a client commits. If it is another's, then that is all it does.
Of(c) == c
\* The clients that commit after one of their requests fails, instead of rolling back
KeepsGoing == {}
\* What a write needs the item to be: "Exists", "Missing", or "Unwritten", which is as it was at the start
Condition(t, r, i) == "None"
\* What a write returns: the "Old" item or the "New" one
Returns(t, r, i) == "Nothing"
\* What a reader is given: values committed at one instant ("Snapshot"), each committed ("Batch"), or not ("Uncommitted")
Kind(reader) == "Snapshot"
\* The rest of the design. All are TRUE in the C#.
SaysWhyRefused == TRUE   \* a client that has lost its lock is not told that its condition failed
LeavesCommitted == TRUE  \* a client that finds its transaction committed does not unlock what it has just locked
ReadsCheckLock == TRUE   \* a read in a transaction fails if it has lost its lock

Range(s) == {s[n] : n \in DOMAIN s}
Items == UNION ({UNION Range(Batches[t]) : t \in Clients} \cup {Reads[r] : r \in Readers})
\* While it is locked, an item that did not exist has a transient row, with only its key
Free(val) == [val |-> val, owner |-> None, applied |-> FALSE, transient |-> FALSE]
IsRead(op) == op \in {"Get", "Check"}
IsReading(t, r) == \A i \in Batches[t][r] : Ops[t][r][i] = "Get"
After(op, val, t) ==
  CASE op = "Update" -> (IF val = None THEN {} ELSE val) \cup {t}
    [] op = "Put" -> {t}
    [] op = "Delete" -> None
    [] OTHER -> val
Holds(condition, val) ==
  CASE condition = "Exists" -> val # None
    [] condition = "Missing" -> val = None
    [] condition = "Unwritten" -> val = {}
    [] OTHER -> TRUE

Commits(state) == state \in {"Committing", "Committed"}
Final(state) == state \in {"Committed", "RolledBack"}
\* How many requests a transaction has. Its version goes up with each, then when it is decided, and when it is finished.
Requests(row) == IF row = None THEN 0 ELSE row.version - (IF row.state = "Active" THEN 1 ELSE IF Final(row.state) THEN 3 ELSE 2)
\* These depend only on the scenario, so are tables, which TLC works out once
ItemsIn == [t \in Clients |-> [n \in 0..Len(Batches[t]) |-> UNION {Batches[t][r] : r \in 1..n}]]
ItemsOf(t, n) == ItemsIn[t][n]
\* RequestDecision.dfy: what a transaction holds an item for, given its first n requests. Only one can do more than get it.
With(t, n, i) == {r \in 1..n : i \in Batches[t][r]}
BatchFor == [t \in Clients |-> [n \in 0..Len(Batches[t]) |-> [i \in Items |->
  LET others == {r \in With(t, n, i) : Ops[t][r][i] # "Get"}
  IN IF With(t, n, i) = {} THEN 0 ELSE CHOOSE r \in IF others = {} THEN With(t, n, i) ELSE others : TRUE]]]
BatchOf(t, n, i) == BatchFor[t][n][i]
Actions == [t \in Clients |-> [n \in 0..Len(Batches[t]) |-> [i \in Items |-> IF BatchOf(t, n, i) = 0 THEN "Get" ELSE Ops[t][BatchOf(t, n, i)][i]]]]
Action(t, n, i) == Actions[t][n][i]
\* The committed values once this transaction has committed
Commit(t, n, vals) == [i \in Items |-> After(Action(t, n, i), vals[i], t)]
\* What a request should be given, if this was the committed value until the transaction committed
Expected(t, r, i, val) ==
  IF Ops[t][r][i] = "Get" THEN After(Action(t, r - 1, i), val, t)
  ELSE IF Returns(t, r, i) = "New" THEN After(Ops[t][r][i], val, t)
  ELSE val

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

\* A holder is what is known of a transaction, and how many requests it had
Sees(saw, holders, i) ==
  LET t == saw[i].owner IN IF t = None THEN "Item" ELSE Decision(saw[i], Action(t, holders[t].requests, i), holders[t].is)
Has(image, i) == image # None /\ i \in DOMAIN image
\* IsPlaceholder in TransactionDecision.dfy: the item as anyone but its transaction's housekeeping sees it
Shown(row) == IF row.transient /\ ~row.applied THEN None ELSE row.val

\* What a request does to its items, given how each was when it was locked, and how many requests its transaction has.
\* A write that was done before is only checked, or not even that if it was a request for one item.
Rewritten(t, r, held) == {i \in Batches[t][r] : held[i].applied /\ ~IsRead(Ops[t][r][i])}
\* An item that does not exist is not read
Reading(t, r, n, held) ==
  {i \in Batches[t][r] : \/ Ops[t][r][i] = "Get" /\ Action(t, n, i) # "Delete" /\ (held[i].applied \/ ~held[i].transient)
                         \/ i \in Rewritten(t, r, held) /\ Returns(t, r, i) = "New"}
\* Items are deleted when they are released, so until then there is only the condition to check
Sending(t, r, held) ==
  {i \in Batches[t][r] \ Rewritten(t, r, held) :
    Ops[t][r][i] \in {"Update", "Put", "Check"} \/ (Ops[t][r][i] = "Delete" /\ Condition(t, r, i) # "None")}

\* Whether an item can be created or deleted during a run
Changing == Missing \cup {i \in Items : \E t \in Clients : \E r \in DOMAIN Batches[t] : i \in Batches[t][r] /\ Ops[t][r][i] = "Delete"}
ComesAndGoes(i) == i \in Changing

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
  before = [t \in Clients |-> None],                               \* what they were before each transaction committed
  got = [c \in Clients |-> <<>>],                                  \* what each request of a client returned
  wrongRefusals = {},                                              \* clients told that a condition failed when it did not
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
  \* The result of asking for an outcome when the transaction has this state
  Result(state, rollback) ==
    IF Commits(state) = ~rollback THEN "ok" ELSE IF rollback THEN "committed" ELSE "rolledback"
  \* What a transaction holds an item for now
  Holding(t, i) == Action(t, Requests(txs[t]), i)
end define;

macro Remember()
begin
  if self \in Clients /\ tx = Of(self) then known[self] := txs[tx]; end if;
end macro;

\* Lock the items of a request
macro Start(request)
begin
  locking := Batches[Of(self)][request]; \* first, as request can depend on batch
  batch := request;
  retried := FALSE;
  goto Acquire;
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
        before[tx] := committed;
        committed := Commit(tx, Requests(seen), committed);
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
      if rollback then
        goto ReadAgain;
      else
        result[self] := "again"; \* it has another request, which has to be done first
        return;
      end if;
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
  backup := [i \in ItemsOf(tx, Requests(seen)) |-> Image(tx, i)];
  unread := ItemsOf(tx, Requests(seen));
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
    with released \in (SUBSET DOMAIN view) \ {{}},
         how = [i \in released |-> Release(Action(tx, Requests(seen), i), ~Commits(seen.state), view[i])] do
      either
        await MayCancel(self);
        cancels := cancels + 1;
        trouble := "busy";
      or
        if \A i \in released : CanRelease(how[i], rows[i], tx) then
          rows := [i \in Items |-> IF i \in released THEN Released(how[i], rows[i], backup[i]) ELSE rows[i]];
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
      unread := ItemsOf(tx, Requests(seen));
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
\* Someone else may have decided the transaction by now, and then this helps to finish it
ReadAgain:
  if ~Exists(tx) then
    result[self] := "notfound";
    return;
  else
    seen := txs[tx];
    Remember();
    goto Decide;
  end if;
end procedure;

\* ProcessRequestAsync for each request, and then CommitTransactionAsync
fair process Client \in Clients
variables
  batch = 1, locking = {}, retried = FALSE, blockers = {},
  held = <<>>,      \* each item of this request, as it was when it was locked
  toSave = <<>>,    \* and what it was before this transaction, if that is needed
  aim = None,       \* the transaction as it was when it started to commit it, if it did not know that every request was done
  going = FALSE,    \* committing, so requests that have been added are done, but none are added
  refused = FALSE;  \* the caller is to be told that a condition failed
begin
Begin:
  if self \in Quick then
    goto Acquire;
  elsif Of(self) # self then
    going := TRUE;
    goto Again;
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
      \* It guesses whether each item exists and has been written, then goes by what it found, and both can be out of date
      await self \notin Quick /\ (going \/ (\E c \in Clients \ {self} : Of(c) = Of(self)) \/ \E i \in Batches[Of(self)][batch] : ComesAndGoes(i));
    end either;
    if retried \/ self \in Quick then
      result[self] := "conflicted";
      goto Fail;
    else
      retried := TRUE;
      locking := Batches[Of(self)][batch];
      goto Acquire;
    end if;
  or
    if self \notin Quick /\ (~Exists(Of(self)) \/ txs[Of(self)].state # "Active") then
      if Exists(Of(self)) then known[self] := txs[Of(self)]; end if;
      result[self] := IF ~Exists(Of(self)) THEN "notfound" ELSE Result(txs[Of(self)].state, FALSE);
      goto Fail;
    else
    \* A quick write is one request. Otherwise there can be several, each to lock some of the items.
    with t = Of(self), wanted \in IF self \in Quick THEN {Batches[self][batch]} ELSE (SUBSET locking) \ {{}} do
      if \A i \in wanted : rows[i].owner = None \/ (rows[i].owner = t /\ self \notin Quick) then
        if self \in Quick then
          with failing = {i \in wanted : ~Holds(Condition(self, batch, i), rows[i].val)} do
            if failing # {} then
              refused := TRUE;
              got[self] := batch :> [i \in failing |-> rows[i].val];
              goto Fail;
            else
              rows := [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.val = After(Ops[self][batch][i], @, self)] ELSE rows[i]];
              decided := decided \cup {self};
              before[self] := committed;
              committed := Commit(self, 1, committed);
              outcome[self] := "ok";
              goto Done;
            end if;
          end with;
        else
          rows := [i \in Items |->
            IF i \in wanted /\ rows[i].owner = None THEN [rows[i] EXCEPT !.owner = t, !.transient = rows[i].val = None] ELSE rows[i]];
          held := [i \in DOMAIN held \cup wanted |->
            IF i \in wanted THEN [transient |-> rows[i].transient, applied |-> rows[i].applied] ELSE held[i]];
          locking := locking \ wanted;
          if locking = {} then goto ReadBackup; else goto Acquire; end if;
        end if;
      elsif retried then
        result[self] := "conflicted";
        goto Fail;
      else
        retried := TRUE;
        locking := Batches[t][batch];
        blockers := {rows[i].owner : i \in wanted} \ {None, t};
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
        skip; \* it released its items before its row was removed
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
  either
    await (\E i \in Batches[Of(self)][batch] : ~IsRead(Ops[Of(self)][batch][i])) /\ MayCancel(self);
    cancels := cancels + 1;
    result[self] := "cancelled";
    goto Fail;
  or
    toSave := [i \in {j \in Batches[Of(self)][batch] :
                 ~IsRead(Ops[Of(self)][batch][j]) /\ rows[j].owner = Of(self) /\ ~rows[j].applied /\ ~rows[j].transient} |-> rows[i].val];
  end either;
SaveBackup:
  either
    await SavesIfActive /\ DOMAIN toSave # {} /\ MayCancel(self);
    cancels := cancels + 1;
    result[self] := "cancelled";
    goto Fail;
  or
    with t = Of(self) do
      if DOMAIN toSave # {} /\ images[t][batch] = None /\ (SavesIfActive => Exists(t) /\ txs[t].state = "Active") then
        images[t][batch] := toSave;
      end if;
      \* If the request has been done before, its items were backed up then
      if \E i \in DOMAIN held : held[i].applied then
        toSave := [i \in {j \in Batches[t][batch] : j \in DOMAIN toSave \/ Has(images[t][batch], j)} |->
          IF Has(images[t][batch], i) THEN images[t][batch][i] ELSE toSave[i]];
      end if;
    end with;
  end either;
Check:
  if ~Exists(Of(self)) then
    result[self] := "notfound";
    goto Revert;
  else
    known[self] := txs[Of(self)];
    if known[self].state # "Active" then
      call Complete(Of(self), ~Commits(known[self].state), known[self]);
      goto Finished;
    else
      goto Apply;
    end if;
  end if;
Finished:
  if result[self] = "cancelled" then
    goto Fail;
  else
    result[self] := Result(known[self].state, FALSE);
    if Commits(known[self].state) /\ LeavesCommitted then goto Fail; end if;
  end if;
Revert:
  \* If it cannot, then whoever finished the transaction has
  with t = Of(self), items = Batches[t][batch], how = [i \in items |-> Release(Action(t, Requests(known[self]), i), TRUE, held[i])] do
    if \A i \in items : CanRelease(how[i], rows[i], t) /\ (how[i] = "Restore" => Has(images[t][batch], i)) then
      rows := [i \in Items |-> IF i \in items THEN Released(how[i], rows[i], Image(t, i)) ELSE rows[i]];
    end if;
  end with;
  goto Fail;
Apply:
  either
    await MayCancel(self);
    cancels := cancels + 1;
    result[self] := "cancelled";
    goto Fail;
  or
    with t = Of(self), items = Batches[t][batch], reading = Reading(t, batch, Requests(known[self]), held), sending = Sending(t, batch, held),
         checking \in {Rewritten(t, batch, held), {}},
         failing = {i \in sending : rows[i].owner = t /\ ~Holds(Condition(t, batch, i), Shown(rows[i]))} do
      if \/ ReadsCheckLock /\ \E i \in reading : rows[i].owner # t
         \/ SaysWhyRefused /\ \E i \in sending \cup checking : rows[i].owner # t \/ rows[i].applied # held[i].applied then
        goto LostLock;
      elsif failing # {} \/ \E i \in sending \cup checking : rows[i].owner # t \/ rows[i].applied # held[i].applied then
        refused := TRUE;
        if Of(self) = self then got[self] := batch :> [i \in failing |-> Shown(rows[i])]; end if;
        if \A i \in sending : Holds(Condition(t, batch, i), committed[i]) then wrongRefusals := wrongRefusals \cup {self}; end if;
        goto Fail;
      else
        if ~going /\ \E i \in items : Ops[t][batch][i] = "Get" \/ Returns(t, batch, i) # "Nothing" then
          got[self] := (batch :> [i \in {j \in items : Ops[t][batch][j] = "Get" \/ Returns(t, batch, j) # "Nothing"} |->
              IF Returns(t, batch, i) = "Old" THEN (IF i \in DOMAIN toSave THEN toSave[i] ELSE None)
              ELSE IF i \in reading THEN rows[i].val
              ELSE IF Returns(t, batch, i) = "New" THEN After(Ops[t][batch][i], rows[i].val, t)
              ELSE None]) @@ got[self];
        end if;
        rows := [i \in Items |->
          IF i \in sending /\ Ops[t][batch][i] \in {"Update", "Put"}
          THEN [rows[i] EXCEPT !.val = After(Ops[t][batch][i], @, t), !.applied = TRUE] ELSE rows[i]];
        toSave := <<>>;
        held := <<>>;
        if going /\ batch < Requests(aim) then
          Start(batch + 1);
        elsif ~going /\ batch < Len(Batches[self]) then
          batch := batch + 1;
          goto AddRequest;
        else
          batch := batch + 1;
          \* Not a later version, which can have a request that has not been done
          call Complete(t, FALSE, IF going THEN aim ELSE known[self]);
          goto Committed;
        end if;
      end if;
    end with;
  end either;
\* It reads the transaction to find out why
LostLock:
  if ~Exists(Of(self)) then
    result[self] := "notfound";
    goto Revert;
  else
    known[self] := txs[Of(self)];
    \* Another process has done this request
    if known[self].state = "Active" then
      if going then goto Again; else Start(batch); end if;
    else
      result[self] := Result(known[self].state, FALSE);
      if Commits(known[self].state) /\ LeavesCommitted then goto Fail; else goto Revert; end if;
    end if;
  end if;
\* CommitTransactionAsync, by a client that does not know that every request was done
Again:
  refused := FALSE;
  held := <<>>;
  toSave := <<>>;
  either
    await known[self] # None; \* it goes by what it last read, however old
  or
    if Exists(Of(self)) then
      known[self] := txs[Of(self)];
    else
      result[self] := "notfound";
      goto Fail;
    end if;
  end either;
LastRead:
  aim := known[self];
  if known[self].state = "Active" /\ batch <= Requests(known[self]) then
    Start(batch);
  else
    call Complete(Of(self), FALSE, known[self]);
  end if;
Committed:
  if result[self] = "ok" then
    outcome[self] := "ok";
    goto Done;
  elsif result[self] = "again" then
    goto Again;
  end if;
Fail:
  \* None of these is used again, so states that differ only in them are the same
  locking := {};
  blockers := {};
  held := <<>>;
  toSave := <<>>;
  retried := FALSE;
  aim := None;
  if going /\ result[self] \in {"ok", "committed"} then
    outcome[self] := "ok"; \* whoever did it
    goto Done;
  elsif self \in Quick \/ Of(self) # self then
    outcome[self] := IF refused THEN "refused" ELSE IF result[self] = "notfound" THEN "unknown" ELSE "threw";
    goto Done;
  elsif self \in KeepsGoing /\ ~going then
    going := TRUE;
    goto Again;
  else
    call Complete(self, TRUE, known[self]);
  end if;
Failed:
  outcome[self] :=
    IF result[self] = "committed" /\ ReportsCommit THEN "ok"
    ELSE IF result[self] = "notfound" THEN "unknown"
    ELSE IF result[self] = "ok" /\ refused THEN "refused"
    ELSE "threw";
end process;

\* CommittedIsolatedGetItemService, and UnCommittedIsolatedGetItemService, which only does the first step
fair process Reader \in Readers
variables
  left = Reads[self],                                \* items still to be read
  sure = <<>>,                                       \* how many requests each has, for transactions known to have committed before the items were read
  saw = <<>>, asking = {}, holders = <<>>, fetching = {}, fetched = <<>>,
  given = <<>>,                                      \* the answer so far
  was = <<>>;                                        \* not in the C#: the values that each item can be said to have had when it was read
begin
Read:
  either
    await Kind(self) # "Batch" /\ Cardinality(Reads[self]) > 1 /\ MayCancel(self);
    cancels := cancels + 1;
    goto Done; \* it throws
  or
    \* DynamoDB reads the items of a batch one at a time, and can leave some for the caller to ask for again
    with read \in IF Kind(self) = "Snapshot" THEN {left} ELSE (SUBSET left) \ {{}},
         skipped \in IF Kind(self) = "Snapshot" THEN {{}} ELSE {{}, read} do
      saw := [i \in read \ skipped |-> rows[i]] @@ saw;
      was := [i \in read \ skipped |->
        {committed[i]} \cup
        (IF Kind(self) # "Uncommitted" \/ rows[i].owner = None THEN {}
         ELSE IF rows[i].owner \notin decided THEN {After(Holding(rows[i].owner, i), committed[i], rows[i].owner)}
         ELSE {before[rows[i].owner][i]})] @@ was; \* an item to be deleted is there until it is released
      left := left \ read;
    end with;
    if left # {} then
      goto Read;
    elsif Kind(self) = "Uncommitted" then
      answer[self] := [i \in DOMAIN saw |-> Shown(saw[i])];
      goto Done;
    else
      asking := {saw[i].owner : i \in DOMAIN saw} \ ({None} \cup DOMAIN sure);
      holders := [t \in DOMAIN sure |-> [is |-> "CommittedBeforeRead", requests |-> sure[t]]];
      fetched := <<>>;
    end if;
  end either;
LookUp:
  while asking # {} do
    with x \in asking do
      holders := holders @@ (x :> [is |-> IF ~Exists(x) THEN "Missing" ELSE IF Commits(txs[x].state) THEN "CommittedSinceRead" ELSE "Uncommitted",
                                   requests |-> Requests(txs[x])]);
      asking := asking \ {x};
    end with;
  end while;
  fetching := {<<saw[i].owner, BatchOf(saw[i].owner, holders[saw[i].owner].requests, i)>> : i \in {j \in DOMAIN saw : Sees(saw, holders, j) = "Image"}};
Fetch:
  while fetching # {} do
    with x \in fetching do
      fetched := fetched @@ (x :> images[x[1]][x[2]]);
      fetching := fetching \ {x};
    end with;
  end while;
  with image = [i \in {j \in DOMAIN saw : Sees(saw, holders, j) = "Image"} |-> fetched[<<saw[i].owner, BatchOf(saw[i].owner, holders[saw[i].owner].requests, i)>>]],
       again = {i \in DOMAIN saw : Sees(saw, holders, i) = "ReadAgain" \/ (i \in DOMAIN image /\ ~Has(image[i], i))} do
    sure := [x \in {y \in DOMAIN holders : holders[y].is \in {"CommittedBeforeRead", "CommittedSinceRead"}} |-> holders[x].requests];
    with found = [i \in DOMAIN saw \ again |->
      CASE Sees(saw, holders, i) = "Item" -> saw[i].val
        [] Sees(saw, holders, i) = "Nothing" -> None
        [] OTHER -> image[i][i]] @@ given do
      saw := <<>>;
      if again = {} then
        answer[self] := found;
      else
        \* The values have to be as of one instant, unless they were asked for in a batch
        left := IF Kind(self) = "Batch" THEN again ELSE Reads[self];
        given := IF Kind(self) = "Batch" THEN found ELSE <<>>;
        goto Read;
      end if;
    end with;
  end with;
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
          committed, before, got, wrongRefusals, answer, crashes, lost, stack

(* define statement *)
Exists(t) == txs[t] # None

MayCancel(p) == cancels < MaxCancels /\ \E q \in (Clients \cup Housekeepers \cup Readers) \ {p} : pc[q] \notin {"Done", "Look"}
Image(t, i) ==
  LET saved == {r \in DOMAIN Batches[t] : images[t][r] # None /\ i \in DOMAIN images[t][r]}
  IN IF saved = {} THEN None ELSE images[t][CHOOSE r \in saved : TRUE][i]

Result(state, rollback) ==
  IF Commits(state) = ~rollback THEN "ok" ELSE IF rollback THEN "committed" ELSE "rolledback"

Holding(t, i) == Action(t, Requests(txs[t]), i)

VARIABLES tx, rollback, seen, view, backup, unread, trouble, batch, locking, 
          retried, blockers, held, toSave, aim, going, refused, left, sure, 
          saw, asking, holders, fetching, fetched, given, was

vars == << pc, rows, txs, images, cancels, known, result, decided, outcome, 
           committed, before, got, wrongRefusals, answer, crashes, lost, 
           stack, tx, rollback, seen, view, backup, unread, trouble, batch, 
           locking, retried, blockers, held, toSave, aim, going, refused, 
           left, sure, saw, asking, holders, fetching, fetched, given, was >>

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
        /\ before = [t \in Clients |-> None]
        /\ got = [c \in Clients |-> <<>>]
        /\ wrongRefusals = {}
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
        /\ held = [self \in Clients |-> <<>>]
        /\ toSave = [self \in Clients |-> <<>>]
        /\ aim = [self \in Clients |-> None]
        /\ going = [self \in Clients |-> FALSE]
        /\ refused = [self \in Clients |-> FALSE]
        (* Process Reader *)
        /\ left = [self \in Readers |-> Reads[self]]
        /\ sure = [self \in Readers |-> <<>>]
        /\ saw = [self \in Readers |-> <<>>]
        /\ asking = [self \in Readers |-> {}]
        /\ holders = [self \in Readers |-> <<>>]
        /\ fetching = [self \in Readers |-> {}]
        /\ fetched = [self \in Readers |-> <<>>]
        /\ given = [self \in Readers |-> <<>>]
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
                                                      committed, before, lost >>
                                 ELSE /\ IF txs[tx[self]].version = seen[self].version
                                            THEN /\ IF ~rollback[self]
                                                       THEN /\ decided' = (decided \cup {tx[self]})
                                                            /\ before' = [before EXCEPT ![tx[self]] = committed]
                                                            /\ committed' = Commit(tx[self], Requests(seen[self]), committed)
                                                       ELSE /\ TRUE
                                                            /\ UNCHANGED << decided, 
                                                                            committed, 
                                                                            before >>
                                                 /\ txs' = [txs EXCEPT ![tx[self]] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF rollback[self] THEN "RollingBack" ELSE "Committing"]]
                                                 /\ \/ /\ seen' = [seen EXCEPT ![self] = txs'[tx[self]]]
                                                       /\ IF self \in Clients /\ tx[self] = Of(self)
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
                                                       THEN /\ IF rollback[self]
                                                                  THEN /\ pc' = [pc EXCEPT ![self] = "ReadAgain"]
                                                                       /\ UNCHANGED << result, 
                                                                                       stack, 
                                                                                       tx, 
                                                                                       rollback, 
                                                                                       seen, 
                                                                                       view, 
                                                                                       backup, 
                                                                                       unread, 
                                                                                       trouble >>
                                                                  ELSE /\ result' = [result EXCEPT ![self] = "again"]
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
                                                       ELSE /\ IF self \in Clients /\ tx[self] = Of(self)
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
                                                                 before, lost >>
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
                                           before, lost >>
                /\ UNCHANGED << rows, images, cancels, outcome, got, 
                                wrongRefusals, answer, crashes, batch, locking, 
                                retried, blockers, held, toSave, aim, going, 
                                refused, left, sure, saw, asking, holders, 
                                fetching, fetched, given, was >>

ReadImages(self) == /\ pc[self] = "ReadImages"
                    /\ backup' = [backup EXCEPT ![self] = [i \in ItemsOf(tx[self], Requests(seen[self])) |-> Image(tx[self], i)]]
                    /\ unread' = [unread EXCEPT ![self] = ItemsOf(tx[self], Requests(seen[self]))]
                    /\ pc' = [pc EXCEPT ![self] = "ReadItems"]
                    /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                    decided, outcome, committed, before, got, 
                                    wrongRefusals, answer, crashes, lost, 
                                    stack, tx, rollback, seen, view, trouble, 
                                    batch, locking, retried, blockers, held, 
                                    toSave, aim, going, refused, left, sure, 
                                    saw, asking, holders, fetching, fetched, 
                                    given, was >>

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
                                   committed, before, got, wrongRefusals, 
                                   answer, crashes, lost, batch, locking, 
                                   retried, blockers, held, toSave, aim, going, 
                                   refused, left, sure, saw, asking, holders, 
                                   fetching, fetched, given, was >>

ReleaseItems(self) == /\ pc[self] = "ReleaseItems"
                      /\ IF DOMAIN view[self] # {}
                            THEN /\ \E released \in (SUBSET DOMAIN view[self]) \ {{}}:
                                      LET how == [i \in released |-> Release(Action(tx[self], Requests(seen[self]), i), ~Commits(seen[self].state), view[self][i])] IN
                                        /\ \/ /\ MayCancel(self)
                                              /\ cancels' = cancels + 1
                                              /\ trouble' = [trouble EXCEPT ![self] = "busy"]
                                              /\ rows' = rows
                                           \/ /\ IF \A i \in released : CanRelease(how[i], rows[i], tx[self])
                                                    THEN /\ rows' = [i \in Items |-> IF i \in released THEN Released(how[i], rows[i], backup[self][i]) ELSE rows[i]]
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
                                                  /\ unread' = [unread EXCEPT ![self] = ItemsOf(tx[self], Requests(seen[self]))]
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
                                      committed, before, got, wrongRefusals, 
                                      answer, crashes, lost, batch, locking, 
                                      retried, blockers, held, toSave, aim, 
                                      going, refused, left, sure, saw, asking, 
                                      holders, fetching, fetched, given, was >>

DeleteImages(self) == /\ pc[self] = "DeleteImages"
                      /\ IF \E r \in DOMAIN images[tx[self]] : images[tx[self]][r] # None
                            THEN /\ \E r \in {n \in DOMAIN images[tx[self]] : images[tx[self]][n] # None}:
                                      images' = [images EXCEPT ![tx[self]][r] = None]
                                 /\ pc' = [pc EXCEPT ![self] = "DeleteImages"]
                            ELSE /\ pc' = [pc EXCEPT ![self] = "Finalise"]
                                 /\ UNCHANGED images
                      /\ UNCHANGED << rows, txs, cancels, known, result, 
                                      decided, outcome, committed, before, got, 
                                      wrongRefusals, answer, crashes, lost, 
                                      stack, tx, rollback, seen, view, backup, 
                                      unread, trouble, batch, locking, retried, 
                                      blockers, held, toSave, aim, going, 
                                      refused, left, sure, saw, asking, 
                                      holders, fetching, fetched, given, was >>

Finalise(self) == /\ pc[self] = "Finalise"
                  /\ IF ~Exists(tx[self])
                        THEN /\ result' = [result EXCEPT ![self] = IF CleansUpLater THEN Result(seen[self].state, rollback[self]) ELSE "notfound"]
                             /\ UNCHANGED << txs, known >>
                        ELSE /\ IF txs[tx[self]].version = seen[self].version
                                   THEN /\ txs' = [txs EXCEPT ![tx[self]] = [seen[self] EXCEPT !.version = @ + 1, !.state = IF Commits(@) THEN "Committed" ELSE "RolledBack"]]
                                   ELSE /\ TRUE
                                        /\ txs' = txs
                             /\ IF self \in Clients /\ tx[self] = Of(self)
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
                                  committed, before, got, wrongRefusals, 
                                  answer, crashes, lost, batch, locking, 
                                  retried, blockers, held, toSave, aim, going, 
                                  refused, left, sure, saw, asking, holders, 
                                  fetching, fetched, given, was >>

ReadAgain(self) == /\ pc[self] = "ReadAgain"
                   /\ IF ~Exists(tx[self])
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
                              /\ known' = known
                         ELSE /\ seen' = [seen EXCEPT ![self] = txs[tx[self]]]
                              /\ IF self \in Clients /\ tx[self] = Of(self)
                                    THEN /\ known' = [known EXCEPT ![self] = txs[tx[self]]]
                                    ELSE /\ TRUE
                                         /\ known' = known
                              /\ pc' = [pc EXCEPT ![self] = "Decide"]
                              /\ UNCHANGED << result, stack, tx, rollback, 
                                              view, backup, unread, trouble >>
                   /\ UNCHANGED << rows, txs, images, cancels, decided, 
                                   outcome, committed, before, got, 
                                   wrongRefusals, answer, crashes, lost, batch, 
                                   locking, retried, blockers, held, toSave, 
                                   aim, going, refused, left, sure, saw, 
                                   asking, holders, fetching, fetched, given, 
                                   was >>

Complete(self) == Decide(self) \/ ReadImages(self) \/ ReadItems(self)
                     \/ ReleaseItems(self) \/ DeleteImages(self)
                     \/ Finalise(self) \/ ReadAgain(self)

Begin(self) == /\ pc[self] = "Begin"
               /\ IF self \in Quick
                     THEN /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                          /\ UNCHANGED << txs, known, going >>
                     ELSE /\ IF Of(self) # self
                                THEN /\ going' = [going EXCEPT ![self] = TRUE]
                                     /\ pc' = [pc EXCEPT ![self] = "Again"]
                                     /\ UNCHANGED << txs, known >>
                                ELSE /\ txs' = [txs EXCEPT ![self] = [state |-> "Active", version |-> 1]]
                                     /\ known' = [known EXCEPT ![self] = txs'[self]]
                                     /\ pc' = [pc EXCEPT ![self] = "AddRequest"]
                                     /\ going' = going
               /\ UNCHANGED << rows, images, cancels, result, decided, outcome, 
                               committed, before, got, wrongRefusals, answer, 
                               crashes, lost, stack, tx, rollback, seen, view, 
                               backup, unread, trouble, batch, locking, 
                               retried, blockers, held, toSave, aim, refused, 
                               left, sure, saw, asking, holders, fetching, 
                               fetched, given, was >>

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
                                    committed, before, got, wrongRefusals, 
                                    answer, crashes, lost, stack, tx, rollback, 
                                    seen, view, backup, unread, trouble, batch, 
                                    blockers, held, toSave, aim, going, 
                                    refused, left, sure, saw, asking, holders, 
                                    fetching, fetched, given, was >>

Acquire(self) == /\ pc[self] = "Acquire"
                 /\ \/ /\ \/ /\ MayCancel(self)
                             /\ cancels' = cancels + 1
                          \/ /\ self \notin Quick /\ (going[self] \/ (\E c \in Clients \ {self} : Of(c) = Of(self)) \/ \E i \in Batches[Of(self)][batch[self]] : ComesAndGoes(i))
                             /\ UNCHANGED cancels
                       /\ IF retried[self] \/ self \in Quick
                             THEN /\ result' = [result EXCEPT ![self] = "conflicted"]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << locking, retried >>
                             ELSE /\ retried' = [retried EXCEPT ![self] = TRUE]
                                  /\ locking' = [locking EXCEPT ![self] = Batches[Of(self)][batch[self]]]
                                  /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                  /\ UNCHANGED result
                       /\ UNCHANGED <<rows, known, decided, outcome, committed, before, got, blockers, held, refused>>
                    \/ /\ IF self \notin Quick /\ (~Exists(Of(self)) \/ txs[Of(self)].state # "Active")
                             THEN /\ IF Exists(Of(self))
                                        THEN /\ known' = [known EXCEPT ![self] = txs[Of(self)]]
                                        ELSE /\ TRUE
                                             /\ known' = known
                                  /\ result' = [result EXCEPT ![self] = IF ~Exists(Of(self)) THEN "notfound" ELSE Result(txs[Of(self)].state, FALSE)]
                                  /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                  /\ UNCHANGED << rows, decided, outcome, 
                                                  committed, before, got, 
                                                  locking, retried, blockers, 
                                                  held, refused >>
                             ELSE /\ LET t == Of(self) IN
                                       \E wanted \in IF self \in Quick THEN {Batches[self][batch[self]]} ELSE (SUBSET locking[self]) \ {{}}:
                                         IF \A i \in wanted : rows[i].owner = None \/ (rows[i].owner = t /\ self \notin Quick)
                                            THEN /\ IF self \in Quick
                                                       THEN /\ LET failing == {i \in wanted : ~Holds(Condition(self, batch[self], i), rows[i].val)} IN
                                                                 IF failing # {}
                                                                    THEN /\ refused' = [refused EXCEPT ![self] = TRUE]
                                                                         /\ got' = [got EXCEPT ![self] = batch[self] :> [i \in failing |-> rows[i].val]]
                                                                         /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                                                         /\ UNCHANGED << rows, 
                                                                                         decided, 
                                                                                         outcome, 
                                                                                         committed, 
                                                                                         before >>
                                                                    ELSE /\ rows' = [i \in Items |-> IF i \in wanted THEN [rows[i] EXCEPT !.val = After(Ops[self][batch[self]][i], @, self)] ELSE rows[i]]
                                                                         /\ decided' = (decided \cup {self})
                                                                         /\ before' = [before EXCEPT ![self] = committed]
                                                                         /\ committed' = Commit(self, 1, committed)
                                                                         /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                                                                         /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                                         /\ UNCHANGED << got, 
                                                                                         refused >>
                                                            /\ UNCHANGED << locking, 
                                                                            held >>
                                                       ELSE /\ rows' =       [i \in Items |->
                                                                       IF i \in wanted /\ rows[i].owner = None THEN [rows[i] EXCEPT !.owner = t, !.transient = rows[i].val = None] ELSE rows[i]]
                                                            /\ held' = [held EXCEPT ![self] =       [i \in DOMAIN held[self] \cup wanted |->
                                                                                              IF i \in wanted THEN [transient |-> rows'[i].transient, applied |-> rows'[i].applied] ELSE held[self][i]]]
                                                            /\ locking' = [locking EXCEPT ![self] = locking[self] \ wanted]
                                                            /\ IF locking'[self] = {}
                                                                  THEN /\ pc' = [pc EXCEPT ![self] = "ReadBackup"]
                                                                  ELSE /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                                            /\ UNCHANGED << decided, 
                                                                            outcome, 
                                                                            committed, 
                                                                            before, 
                                                                            got, 
                                                                            refused >>
                                                 /\ UNCHANGED << result, 
                                                                 retried, 
                                                                 blockers >>
                                            ELSE /\ IF retried[self]
                                                       THEN /\ result' = [result EXCEPT ![self] = "conflicted"]
                                                            /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                                            /\ UNCHANGED << locking, 
                                                                            retried, 
                                                                            blockers >>
                                                       ELSE /\ retried' = [retried EXCEPT ![self] = TRUE]
                                                            /\ locking' = [locking EXCEPT ![self] = Batches[t][batch[self]]]
                                                            /\ blockers' = [blockers EXCEPT ![self] = {rows[i].owner : i \in wanted} \ {None, t}]
                                                            /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                                                            /\ UNCHANGED result
                                                 /\ UNCHANGED << rows, decided, 
                                                                 outcome, 
                                                                 committed, 
                                                                 before, got, 
                                                                 held, refused >>
                                  /\ known' = known
                       /\ UNCHANGED cancels
                 /\ UNCHANGED << txs, images, wrongRefusals, answer, crashes, 
                                 lost, stack, tx, rollback, seen, view, backup, 
                                 unread, trouble, batch, toSave, aim, going, 
                                 left, sure, saw, asking, holders, fetching, 
                                 fetched, given, was >>

Resolve(self) == /\ pc[self] = "Resolve"
                 /\ IF blockers[self] # {}
                       THEN /\ \E b \in blockers[self]:
                                 /\ blockers' = [blockers EXCEPT ![self] = blockers[self] \ {b}]
                                 /\ IF ~Exists(b)
                                       THEN /\ TRUE
                                            /\ pc' = [pc EXCEPT ![self] = "Resolved"]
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
                       ELSE /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                            /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                            backup, unread, trouble, blockers >>
                 /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                 decided, outcome, committed, before, got, 
                                 wrongRefusals, answer, crashes, lost, batch, 
                                 locking, retried, held, toSave, aim, going, 
                                 refused, left, sure, saw, asking, holders, 
                                 fetching, fetched, given, was >>

Resolved(self) == /\ pc[self] = "Resolved"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = None]
                             /\ pc' = [pc EXCEPT ![self] = "Resolve"]
                  /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                  outcome, committed, before, got, 
                                  wrongRefusals, answer, crashes, lost, stack, 
                                  tx, rollback, seen, view, backup, unread, 
                                  trouble, batch, locking, retried, blockers, 
                                  held, toSave, aim, going, refused, left, 
                                  sure, saw, asking, holders, fetching, 
                                  fetched, given, was >>

ReadBackup(self) == /\ pc[self] = "ReadBackup"
                    /\ \/ /\ (\E i \in Batches[Of(self)][batch[self]] : ~IsRead(Ops[Of(self)][batch[self]][i])) /\ MayCancel(self)
                          /\ cancels' = cancels + 1
                          /\ result' = [result EXCEPT ![self] = "cancelled"]
                          /\ pc' = [pc EXCEPT ![self] = "Fail"]
                          /\ UNCHANGED toSave
                       \/ /\ toSave' = [toSave EXCEPT ![self] = [i \in {j \in Batches[Of(self)][batch[self]] :
                                                                   ~IsRead(Ops[Of(self)][batch[self]][j]) /\ rows[j].owner = Of(self) /\ ~rows[j].applied /\ ~rows[j].transient} |-> rows[i].val]]
                          /\ pc' = [pc EXCEPT ![self] = "SaveBackup"]
                          /\ UNCHANGED <<cancels, result>>
                    /\ UNCHANGED << rows, txs, images, known, decided, outcome, 
                                    committed, before, got, wrongRefusals, 
                                    answer, crashes, lost, stack, tx, rollback, 
                                    seen, view, backup, unread, trouble, batch, 
                                    locking, retried, blockers, held, aim, 
                                    going, refused, left, sure, saw, asking, 
                                    holders, fetching, fetched, given, was >>

SaveBackup(self) == /\ pc[self] = "SaveBackup"
                    /\ \/ /\ SavesIfActive /\ DOMAIN toSave[self] # {} /\ MayCancel(self)
                          /\ cancels' = cancels + 1
                          /\ result' = [result EXCEPT ![self] = "cancelled"]
                          /\ pc' = [pc EXCEPT ![self] = "Fail"]
                          /\ UNCHANGED <<images, toSave>>
                       \/ /\ LET t == Of(self) IN
                               /\ IF DOMAIN toSave[self] # {} /\ images[t][batch[self]] = None /\ (SavesIfActive => Exists(t) /\ txs[t].state = "Active")
                                     THEN /\ images' = [images EXCEPT ![t][batch[self]] = toSave[self]]
                                     ELSE /\ TRUE
                                          /\ UNCHANGED images
                               /\ IF \E i \in DOMAIN held[self] : held[self][i].applied
                                     THEN /\ toSave' = [toSave EXCEPT ![self] =         [i \in {j \in Batches[t][batch[self]] : j \in DOMAIN toSave[self] \/ Has(images'[t][batch[self]], j)} |->
                                                                                IF Has(images'[t][batch[self]], i) THEN images'[t][batch[self]][i] ELSE toSave[self][i]]]
                                     ELSE /\ TRUE
                                          /\ UNCHANGED toSave
                          /\ pc' = [pc EXCEPT ![self] = "Check"]
                          /\ UNCHANGED <<cancels, result>>
                    /\ UNCHANGED << rows, txs, known, decided, outcome, 
                                    committed, before, got, wrongRefusals, 
                                    answer, crashes, lost, stack, tx, rollback, 
                                    seen, view, backup, unread, trouble, batch, 
                                    locking, retried, blockers, held, aim, 
                                    going, refused, left, sure, saw, asking, 
                                    holders, fetching, fetched, given, was >>

Check(self) == /\ pc[self] = "Check"
               /\ IF ~Exists(Of(self))
                     THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                          /\ pc' = [pc EXCEPT ![self] = "Revert"]
                          /\ UNCHANGED << known, stack, tx, rollback, seen, 
                                          view, backup, unread, trouble >>
                     ELSE /\ known' = [known EXCEPT ![self] = txs[Of(self)]]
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
                                        /\ tx' = [tx EXCEPT ![self] = Of(self)]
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
                               committed, before, got, wrongRefusals, answer, 
                               crashes, lost, batch, locking, retried, 
                               blockers, held, toSave, aim, going, refused, 
                               left, sure, saw, asking, holders, fetching, 
                               fetched, given, was >>

Finished(self) == /\ pc[self] = "Finished"
                  /\ IF result[self] = "cancelled"
                        THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                             /\ UNCHANGED result
                        ELSE /\ result' = [result EXCEPT ![self] = Result(known[self].state, FALSE)]
                             /\ IF Commits(known[self].state) /\ LeavesCommitted
                                   THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                   ELSE /\ pc' = [pc EXCEPT ![self] = "Revert"]
                  /\ UNCHANGED << rows, txs, images, cancels, known, decided, 
                                  outcome, committed, before, got, 
                                  wrongRefusals, answer, crashes, lost, stack, 
                                  tx, rollback, seen, view, backup, unread, 
                                  trouble, batch, locking, retried, blockers, 
                                  held, toSave, aim, going, refused, left, 
                                  sure, saw, asking, holders, fetching, 
                                  fetched, given, was >>

Revert(self) == /\ pc[self] = "Revert"
                /\ LET t == Of(self) IN
                     LET items == Batches[t][batch[self]] IN
                       LET how == [i \in items |-> Release(Action(t, Requests(known[self]), i), TRUE, held[self][i])] IN
                         IF \A i \in items : CanRelease(how[i], rows[i], t) /\ (how[i] = "Restore" => Has(images[t][batch[self]], i))
                            THEN /\ rows' = [i \in Items |-> IF i \in items THEN Released(how[i], rows[i], Image(t, i)) ELSE rows[i]]
                            ELSE /\ TRUE
                                 /\ rows' = rows
                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                /\ UNCHANGED << txs, images, cancels, known, result, decided, 
                                outcome, committed, before, got, wrongRefusals, 
                                answer, crashes, lost, stack, tx, rollback, 
                                seen, view, backup, unread, trouble, batch, 
                                locking, retried, blockers, held, toSave, aim, 
                                going, refused, left, sure, saw, asking, 
                                holders, fetching, fetched, given, was >>

Apply(self) == /\ pc[self] = "Apply"
               /\ \/ /\ MayCancel(self)
                     /\ cancels' = cancels + 1
                     /\ result' = [result EXCEPT ![self] = "cancelled"]
                     /\ pc' = [pc EXCEPT ![self] = "Fail"]
                     /\ UNCHANGED <<rows, got, wrongRefusals, stack, tx, rollback, seen, view, backup, unread, trouble, batch, locking, retried, held, toSave, refused>>
                  \/ /\ LET t == Of(self) IN
                          LET items == Batches[t][batch[self]] IN
                            LET reading == Reading(t, batch[self], Requests(known[self]), held[self]) IN
                              LET sending == Sending(t, batch[self], held[self]) IN
                                \E checking \in {Rewritten(t, batch[self], held[self]), {}}:
                                  LET failing == {i \in sending : rows[i].owner = t /\ ~Holds(Condition(t, batch[self], i), Shown(rows[i]))} IN
                                    IF \/ ReadsCheckLock /\ \E i \in reading : rows[i].owner # t
                                       \/ SaysWhyRefused /\ \E i \in sending \cup checking : rows[i].owner # t \/ rows[i].applied # held[self][i].applied
                                       THEN /\ pc' = [pc EXCEPT ![self] = "LostLock"]
                                            /\ UNCHANGED << rows, got, 
                                                            wrongRefusals, 
                                                            stack, tx, 
                                                            rollback, seen, 
                                                            view, backup, 
                                                            unread, trouble, 
                                                            batch, locking, 
                                                            retried, held, 
                                                            toSave, refused >>
                                       ELSE /\ IF failing # {} \/ \E i \in sending \cup checking : rows[i].owner # t \/ rows[i].applied # held[self][i].applied
                                                  THEN /\ refused' = [refused EXCEPT ![self] = TRUE]
                                                       /\ IF Of(self) = self
                                                             THEN /\ got' = [got EXCEPT ![self] = batch[self] :> [i \in failing |-> Shown(rows[i])]]
                                                             ELSE /\ TRUE
                                                                  /\ got' = got
                                                       /\ IF \A i \in sending : Holds(Condition(t, batch[self], i), committed[i])
                                                             THEN /\ wrongRefusals' = (wrongRefusals \cup {self})
                                                             ELSE /\ TRUE
                                                                  /\ UNCHANGED wrongRefusals
                                                       /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                                       /\ UNCHANGED << rows, 
                                                                       stack, 
                                                                       tx, 
                                                                       rollback, 
                                                                       seen, 
                                                                       view, 
                                                                       backup, 
                                                                       unread, 
                                                                       trouble, 
                                                                       batch, 
                                                                       locking, 
                                                                       retried, 
                                                                       held, 
                                                                       toSave >>
                                                  ELSE /\ IF ~going[self] /\ \E i \in items : Ops[t][batch[self]][i] = "Get" \/ Returns(t, batch[self], i) # "Nothing"
                                                             THEN /\ got' = [got EXCEPT ![self] =          (batch[self] :> [i \in {j \in items : Ops[t][batch[self]][j] = "Get" \/ Returns(t, batch[self], j) # "Nothing"} |->
                                                                                                  IF Returns(t, batch[self], i) = "Old" THEN (IF i \in DOMAIN toSave[self] THEN toSave[self][i] ELSE None)
                                                                                                  ELSE IF i \in reading THEN rows[i].val
                                                                                                  ELSE IF Returns(t, batch[self], i) = "New" THEN After(Ops[t][batch[self]][i], rows[i].val, t)
                                                                                                  ELSE None]) @@ got[self]]
                                                             ELSE /\ TRUE
                                                                  /\ got' = got
                                                       /\ rows' =       [i \in Items |->
                                                                  IF i \in sending /\ Ops[t][batch[self]][i] \in {"Update", "Put"}
                                                                  THEN [rows[i] EXCEPT !.val = After(Ops[t][batch[self]][i], @, t), !.applied = TRUE] ELSE rows[i]]
                                                       /\ toSave' = [toSave EXCEPT ![self] = <<>>]
                                                       /\ held' = [held EXCEPT ![self] = <<>>]
                                                       /\ IF going[self] /\ batch[self] < Requests(aim[self])
                                                             THEN /\ locking' = [locking EXCEPT ![self] = Batches[Of(self)][(batch[self] + 1)]]
                                                                  /\ batch' = [batch EXCEPT ![self] = batch[self] + 1]
                                                                  /\ retried' = [retried EXCEPT ![self] = FALSE]
                                                                  /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                                                  /\ UNCHANGED << stack, 
                                                                                  tx, 
                                                                                  rollback, 
                                                                                  seen, 
                                                                                  view, 
                                                                                  backup, 
                                                                                  unread, 
                                                                                  trouble >>
                                                             ELSE /\ IF ~going[self] /\ batch[self] < Len(Batches[self])
                                                                        THEN /\ batch' = [batch EXCEPT ![self] = batch[self] + 1]
                                                                             /\ pc' = [pc EXCEPT ![self] = "AddRequest"]
                                                                             /\ UNCHANGED << stack, 
                                                                                             tx, 
                                                                                             rollback, 
                                                                                             seen, 
                                                                                             view, 
                                                                                             backup, 
                                                                                             unread, 
                                                                                             trouble >>
                                                                        ELSE /\ batch' = [batch EXCEPT ![self] = batch[self] + 1]
                                                                             /\ /\ rollback' = [rollback EXCEPT ![self] = FALSE]
                                                                                /\ seen' = [seen EXCEPT ![self] = IF going[self] THEN aim[self] ELSE known[self]]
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
                                                                                /\ tx' = [tx EXCEPT ![self] = t]
                                                                             /\ view' = [view EXCEPT ![self] = <<>>]
                                                                             /\ backup' = [backup EXCEPT ![self] = <<>>]
                                                                             /\ unread' = [unread EXCEPT ![self] = {}]
                                                                             /\ trouble' = [trouble EXCEPT ![self] = None]
                                                                             /\ pc' = [pc EXCEPT ![self] = "Decide"]
                                                                  /\ UNCHANGED << locking, 
                                                                                  retried >>
                                                       /\ UNCHANGED << wrongRefusals, 
                                                                       refused >>
                     /\ UNCHANGED <<cancels, result>>
               /\ UNCHANGED << txs, images, known, decided, outcome, committed, 
                               before, answer, crashes, lost, blockers, aim, 
                               going, left, sure, saw, asking, holders, 
                               fetching, fetched, given, was >>

LostLock(self) == /\ pc[self] = "LostLock"
                  /\ IF ~Exists(Of(self))
                        THEN /\ result' = [result EXCEPT ![self] = "notfound"]
                             /\ pc' = [pc EXCEPT ![self] = "Revert"]
                             /\ UNCHANGED << known, batch, locking, retried >>
                        ELSE /\ known' = [known EXCEPT ![self] = txs[Of(self)]]
                             /\ IF known'[self].state = "Active"
                                   THEN /\ IF going[self]
                                              THEN /\ pc' = [pc EXCEPT ![self] = "Again"]
                                                   /\ UNCHANGED << batch, 
                                                                   locking, 
                                                                   retried >>
                                              ELSE /\ locking' = [locking EXCEPT ![self] = Batches[Of(self)][batch[self]]]
                                                   /\ batch' = [batch EXCEPT ![self] = batch[self]]
                                                   /\ retried' = [retried EXCEPT ![self] = FALSE]
                                                   /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                                        /\ UNCHANGED result
                                   ELSE /\ result' = [result EXCEPT ![self] = Result(known'[self].state, FALSE)]
                                        /\ IF Commits(known'[self].state) /\ LeavesCommitted
                                              THEN /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                              ELSE /\ pc' = [pc EXCEPT ![self] = "Revert"]
                                        /\ UNCHANGED << batch, locking, 
                                                        retried >>
                  /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                                  committed, before, got, wrongRefusals, 
                                  answer, crashes, lost, stack, tx, rollback, 
                                  seen, view, backup, unread, trouble, 
                                  blockers, held, toSave, aim, going, refused, 
                                  left, sure, saw, asking, holders, fetching, 
                                  fetched, given, was >>

Again(self) == /\ pc[self] = "Again"
               /\ refused' = [refused EXCEPT ![self] = FALSE]
               /\ held' = [held EXCEPT ![self] = <<>>]
               /\ toSave' = [toSave EXCEPT ![self] = <<>>]
               /\ \/ /\ known[self] # None
                     /\ pc' = [pc EXCEPT ![self] = "LastRead"]
                     /\ UNCHANGED <<known, result>>
                  \/ /\ IF Exists(Of(self))
                           THEN /\ known' = [known EXCEPT ![self] = txs[Of(self)]]
                                /\ pc' = [pc EXCEPT ![self] = "LastRead"]
                                /\ UNCHANGED result
                           ELSE /\ result' = [result EXCEPT ![self] = "notfound"]
                                /\ pc' = [pc EXCEPT ![self] = "Fail"]
                                /\ known' = known
               /\ UNCHANGED << rows, txs, images, cancels, decided, outcome, 
                               committed, before, got, wrongRefusals, answer, 
                               crashes, lost, stack, tx, rollback, seen, view, 
                               backup, unread, trouble, batch, locking, 
                               retried, blockers, aim, going, left, sure, saw, 
                               asking, holders, fetching, fetched, given, was >>

LastRead(self) == /\ pc[self] = "LastRead"
                  /\ aim' = [aim EXCEPT ![self] = known[self]]
                  /\ IF known[self].state = "Active" /\ batch[self] <= Requests(known[self])
                        THEN /\ locking' = [locking EXCEPT ![self] = Batches[Of(self)][batch[self]]]
                             /\ batch' = [batch EXCEPT ![self] = batch[self]]
                             /\ retried' = [retried EXCEPT ![self] = FALSE]
                             /\ pc' = [pc EXCEPT ![self] = "Acquire"]
                             /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                             backup, unread, trouble >>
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
                                /\ tx' = [tx EXCEPT ![self] = Of(self)]
                             /\ view' = [view EXCEPT ![self] = <<>>]
                             /\ backup' = [backup EXCEPT ![self] = <<>>]
                             /\ unread' = [unread EXCEPT ![self] = {}]
                             /\ trouble' = [trouble EXCEPT ![self] = None]
                             /\ pc' = [pc EXCEPT ![self] = "Decide"]
                             /\ UNCHANGED << batch, locking, retried >>
                  /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                  decided, outcome, committed, before, got, 
                                  wrongRefusals, answer, crashes, lost, 
                                  blockers, held, toSave, going, refused, left, 
                                  sure, saw, asking, holders, fetching, 
                                  fetched, given, was >>

Committed(self) == /\ pc[self] = "Committed"
                   /\ IF result[self] = "ok"
                         THEN /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                              /\ pc' = [pc EXCEPT ![self] = "Done"]
                         ELSE /\ IF result[self] = "again"
                                    THEN /\ pc' = [pc EXCEPT ![self] = "Again"]
                                    ELSE /\ pc' = [pc EXCEPT ![self] = "Fail"]
                              /\ UNCHANGED outcome
                   /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                   decided, committed, before, got, 
                                   wrongRefusals, answer, crashes, lost, stack, 
                                   tx, rollback, seen, view, backup, unread, 
                                   trouble, batch, locking, retried, blockers, 
                                   held, toSave, aim, going, refused, left, 
                                   sure, saw, asking, holders, fetching, 
                                   fetched, given, was >>

Fail(self) == /\ pc[self] = "Fail"
              /\ locking' = [locking EXCEPT ![self] = {}]
              /\ blockers' = [blockers EXCEPT ![self] = {}]
              /\ held' = [held EXCEPT ![self] = <<>>]
              /\ toSave' = [toSave EXCEPT ![self] = <<>>]
              /\ retried' = [retried EXCEPT ![self] = FALSE]
              /\ aim' = [aim EXCEPT ![self] = None]
              /\ IF going[self] /\ result[self] \in {"ok", "committed"}
                    THEN /\ outcome' = [outcome EXCEPT ![self] = "ok"]
                         /\ pc' = [pc EXCEPT ![self] = "Done"]
                         /\ UNCHANGED << stack, tx, rollback, seen, view, 
                                         backup, unread, trouble, going >>
                    ELSE /\ IF self \in Quick \/ Of(self) # self
                               THEN /\ outcome' = [outcome EXCEPT ![self] = IF refused[self] THEN "refused" ELSE IF result[self] = "notfound" THEN "unknown" ELSE "threw"]
                                    /\ pc' = [pc EXCEPT ![self] = "Done"]
                                    /\ UNCHANGED << stack, tx, rollback, seen, 
                                                    view, backup, unread, 
                                                    trouble, going >>
                               ELSE /\ IF self \in KeepsGoing /\ ~going[self]
                                          THEN /\ going' = [going EXCEPT ![self] = TRUE]
                                               /\ pc' = [pc EXCEPT ![self] = "Again"]
                                               /\ UNCHANGED << stack, tx, 
                                                               rollback, seen, 
                                                               view, backup, 
                                                               unread, trouble >>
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
                                               /\ going' = going
                                    /\ UNCHANGED outcome
              /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                              decided, committed, before, got, wrongRefusals, 
                              answer, crashes, lost, batch, refused, left, 
                              sure, saw, asking, holders, fetching, fetched, 
                              given, was >>

Failed(self) == /\ pc[self] = "Failed"
                /\ outcome' = [outcome EXCEPT ![self] = IF result[self] = "committed" /\ ReportsCommit THEN "ok"
                                                        ELSE IF result[self] = "notfound" THEN "unknown"
                                                        ELSE IF result[self] = "ok" /\ refused[self] THEN "refused"
                                                        ELSE "threw"]
                /\ pc' = [pc EXCEPT ![self] = "Done"]
                /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                decided, committed, before, got, wrongRefusals, 
                                answer, crashes, lost, stack, tx, rollback, 
                                seen, view, backup, unread, trouble, batch, 
                                locking, retried, blockers, held, toSave, aim, 
                                going, refused, left, sure, saw, asking, 
                                holders, fetching, fetched, given, was >>

Client(self) == Begin(self) \/ AddRequest(self) \/ Acquire(self)
                   \/ Resolve(self) \/ Resolved(self) \/ ReadBackup(self)
                   \/ SaveBackup(self) \/ Check(self) \/ Finished(self)
                   \/ Revert(self) \/ Apply(self) \/ LostLock(self)
                   \/ Again(self) \/ LastRead(self) \/ Committed(self)
                   \/ Fail(self) \/ Failed(self)

Read(self) == /\ pc[self] = "Read"
              /\ \/ /\ Kind(self) # "Batch" /\ Cardinality(Reads[self]) > 1 /\ MayCancel(self)
                    /\ cancels' = cancels + 1
                    /\ pc' = [pc EXCEPT ![self] = "Done"]
                    /\ UNCHANGED <<answer, left, saw, asking, holders, fetched, was>>
                 \/ /\ \E read \in IF Kind(self) = "Snapshot" THEN {left[self]} ELSE (SUBSET left[self]) \ {{}}:
                         \E skipped \in IF Kind(self) = "Snapshot" THEN {{}} ELSE {{}, read}:
                           /\ saw' = [saw EXCEPT ![self] = [i \in read \ skipped |-> rows[i]] @@ saw[self]]
                           /\ was' = [was EXCEPT ![self] =      [i \in read \ skipped |->
                                                           {committed[i]} \cup
                                                           (IF Kind(self) # "Uncommitted" \/ rows[i].owner = None THEN {}
                                                            ELSE IF rows[i].owner \notin decided THEN {After(Holding(rows[i].owner, i), committed[i], rows[i].owner)}
                                                            ELSE {before[rows[i].owner][i]})] @@ was[self]]
                           /\ left' = [left EXCEPT ![self] = left[self] \ read]
                    /\ IF left'[self] # {}
                          THEN /\ pc' = [pc EXCEPT ![self] = "Read"]
                               /\ UNCHANGED << answer, asking, holders, 
                                               fetched >>
                          ELSE /\ IF Kind(self) = "Uncommitted"
                                     THEN /\ answer' = [answer EXCEPT ![self] = [i \in DOMAIN saw'[self] |-> Shown(saw'[self][i])]]
                                          /\ pc' = [pc EXCEPT ![self] = "Done"]
                                          /\ UNCHANGED << asking, holders, 
                                                          fetched >>
                                     ELSE /\ asking' = [asking EXCEPT ![self] = {saw'[self][i].owner : i \in DOMAIN saw'[self]} \ ({None} \cup DOMAIN sure[self])]
                                          /\ holders' = [holders EXCEPT ![self] = [t \in DOMAIN sure[self] |-> [is |-> "CommittedBeforeRead", requests |-> sure[self][t]]]]
                                          /\ fetched' = [fetched EXCEPT ![self] = <<>>]
                                          /\ pc' = [pc EXCEPT ![self] = "LookUp"]
                                          /\ UNCHANGED answer
                    /\ UNCHANGED cancels
              /\ UNCHANGED << rows, txs, images, known, result, decided, 
                              outcome, committed, before, got, wrongRefusals, 
                              crashes, lost, stack, tx, rollback, seen, view, 
                              backup, unread, trouble, batch, locking, retried, 
                              blockers, held, toSave, aim, going, refused, 
                              sure, fetching, given >>

LookUp(self) == /\ pc[self] = "LookUp"
                /\ IF asking[self] # {}
                      THEN /\ \E x \in asking[self]:
                                /\ holders' = [holders EXCEPT ![self] = holders[self] @@ (x :> [is |-> IF ~Exists(x) THEN "Missing" ELSE IF Commits(txs[x].state) THEN "CommittedSinceRead" ELSE "Uncommitted",
                                                                                                requests |-> Requests(txs[x])])]
                                /\ asking' = [asking EXCEPT ![self] = asking[self] \ {x}]
                           /\ pc' = [pc EXCEPT ![self] = "LookUp"]
                           /\ UNCHANGED fetching
                      ELSE /\ fetching' = [fetching EXCEPT ![self] = {<<saw[self][i].owner, BatchOf(saw[self][i].owner, holders[self][saw[self][i].owner].requests, i)>> : i \in {j \in DOMAIN saw[self] : Sees(saw[self], holders[self], j) = "Image"}}]
                           /\ pc' = [pc EXCEPT ![self] = "Fetch"]
                           /\ UNCHANGED << asking, holders >>
                /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                                decided, outcome, committed, before, got, 
                                wrongRefusals, answer, crashes, lost, stack, 
                                tx, rollback, seen, view, backup, unread, 
                                trouble, batch, locking, retried, blockers, 
                                held, toSave, aim, going, refused, left, sure, 
                                saw, fetched, given, was >>

Fetch(self) == /\ pc[self] = "Fetch"
               /\ IF fetching[self] # {}
                     THEN /\ \E x \in fetching[self]:
                               /\ fetched' = [fetched EXCEPT ![self] = fetched[self] @@ (x :> images[x[1]][x[2]])]
                               /\ fetching' = [fetching EXCEPT ![self] = fetching[self] \ {x}]
                          /\ pc' = [pc EXCEPT ![self] = "Fetch"]
                          /\ UNCHANGED << answer, left, sure, saw, given >>
                     ELSE /\ LET image == [i \in {j \in DOMAIN saw[self] : Sees(saw[self], holders[self], j) = "Image"} |-> fetched[self][<<saw[self][i].owner, BatchOf(saw[self][i].owner, holders[self][saw[self][i].owner].requests, i)>>]] IN
                               LET again == {i \in DOMAIN saw[self] : Sees(saw[self], holders[self], i) = "ReadAgain" \/ (i \in DOMAIN image /\ ~Has(image[i], i))} IN
                                 /\ sure' = [sure EXCEPT ![self] = [x \in {y \in DOMAIN holders[self] : holders[self][y].is \in {"CommittedBeforeRead", "CommittedSinceRead"}} |-> holders[self][x].requests]]
                                 /\ LET found ==            [i \in DOMAIN saw[self] \ again |->
                                                 CASE Sees(saw[self], holders[self], i) = "Item" -> saw[self][i].val
                                                   [] Sees(saw[self], holders[self], i) = "Nothing" -> None
                                                   [] OTHER -> image[i][i]] @@ given[self] IN
                                      /\ saw' = [saw EXCEPT ![self] = <<>>]
                                      /\ IF again = {}
                                            THEN /\ answer' = [answer EXCEPT ![self] = found]
                                                 /\ pc' = [pc EXCEPT ![self] = "Done"]
                                                 /\ UNCHANGED << left, given >>
                                            ELSE /\ left' = [left EXCEPT ![self] = IF Kind(self) = "Batch" THEN again ELSE Reads[self]]
                                                 /\ given' = [given EXCEPT ![self] = IF Kind(self) = "Batch" THEN found ELSE <<>>]
                                                 /\ pc' = [pc EXCEPT ![self] = "Read"]
                                                 /\ UNCHANGED answer
                          /\ UNCHANGED << fetching, fetched >>
               /\ UNCHANGED << rows, txs, images, cancels, known, result, 
                               decided, outcome, committed, before, got, 
                               wrongRefusals, crashes, lost, stack, tx, 
                               rollback, seen, view, backup, unread, trouble, 
                               batch, locking, retried, blockers, held, toSave, 
                               aim, going, refused, asking, holders, was >>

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
                              outcome, committed, before, got, wrongRefusals, 
                              answer, crashes, lost, batch, locking, retried, 
                              blockers, held, toSave, aim, going, refused, 
                              left, sure, saw, asking, holders, fetching, 
                              fetched, given, was >>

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
  /\ UNCHANGED <<rows, txs, images, cancels, known, result, decided, outcome, committed, before, got, wrongRefusals,
                 answer, lost, tx, rollback, seen, view, backup, unread, trouble, batch, locking, retried, blockers, held,
                 toSave, aim, going, refused, left, sure, saw, asking, holders, fetching, fetched, given, was>>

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
    ELSE IF row.owner \in decided THEN Holding(row.owner, i) = "Delete" \/ row.val = committed[i]
    ELSE IF ~row.applied THEN row.val = committed[i]
    ELSE committed[i] = IF row.transient THEN None ELSE Image(row.owner, i)

\* If a transaction has committed, then every lock it still has is on an item that it has written, or did not need to
AllOrNothing == \A i \in Items : rows[i].owner \in decided /\ Holding(rows[i].owner, i) \in {"Update", "Put"} => rows[i].applied

\* What a transaction was given is still so when it commits. Any other read gives what each item was when it was read, and all at once
\* unless it was in a batch.
ReadsAreRight ==
  /\ \A c \in Clients \cap decided : \A r \in DOMAIN got[c] : \A i \in DOMAIN got[c][r] :
       got[c][r][i] = Expected(c, r, i, before[c][i])
  /\ \A r \in Readers : answer[r] # None => \A i \in DOMAIN answer[r] : answer[r][i] \in was[r][i]

\* A client is only told that a condition failed if it did
RefusalsAreRight == wrongRefusals = {}

\* Whoever finds a locked item can find out who locked it, and finish that transaction
NoStrandedLocks == \A i \in Items : rows[i].owner # None => Exists(rows[i].owner) /\ ~Final(txs[rows[i].owner].state)

\* Nothing looks for the backups of a transaction that is finished, so none can be left
NoBackupsLeft == \A t \in Clients : ~Exists(t) \/ Final(txs[t].state) => \A r \in DOMAIN images[t] : images[t][r] = None

\* A call says it succeeded if it committed, and only then. Whoever made the transaction can only fail to find
\* out if its record is removed after either someone else commits it, or the response to the commit is lost.
CallersAreToldTheTruth ==
  \A c \in Clients :
    CASE outcome[c] = "ok" -> Of(c) \in decided
      [] outcome[c] = "unknown" -> Of(c) \notin decided \/ Of(c) # c \/ (~Exists(Of(c)) /\ (lost > 0 \/ \E other \in Clients \ {Of(c)} : Of(other) = Of(c)))
      [] outcome[c] \in {"threw", "refused"} -> Of(c) \notin decided \/ Of(c) # c
      [] OTHER -> TRUE

\* Every call ends
CallsEnd == \A c \in Clients : <>(pc[c] = "Done")

\* No item stays locked, even if whoever locked it has crashed. This needs housekeeping, or
\* another write to the item.
LocksEnd == \A i \in Items : []<>(rows[i].owner = None)

Symmetry == Permutations(Housekeepers)
=============================================================================
