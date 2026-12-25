// What every store of RDF triples promises (IRDFTripleStore), whichever it is.
//
// Proved here:
//  - A write is all or nothing, and its conditions are on the items as they were
//    before it, so applying the parts in turn is the same as applying them at once,
//    as DynamoDB does.
//  - Reading every page returns each item that was there throughout exactly once, in
//    order, whatever is written meanwhile.
//  - A page from DynamoDB is the same as one from memory, however DynamoDB divides it,
//    and whatever rows it has for items that do not exist.
include "StoreDecision.dfy"

module StoreWrites {
  import opened LockDecision
  import opened StoreDecision

  type Key(==, !new)
  type Value(==, !new)

  datatype Item = Item(value: Value, version: Option<Version>)
  type Items = map<Key, Item>

  datatype Part = Part(key: Key, request: Request, item: Item)
  datatype Result = Applied(items: Items) | ConflictError | InvalidError

  function At(items: Items, key: Key): Stored {
    if key in items then Present(items[key].version) else Missing
  }

  // The item after the part, given the item before it
  function After(before: Option<Item>, part: Part, effect: Effect): Option<Item> {
    match effect
      case WriteItem => Some(part.item)
      case WriteEdges(edges) =>
        if before.Some? && before.value.version.Some?
        then Some(before.value.(version := Some(before.value.version.value.(edges := edges))))
        else before
      case DeleteItem => None
      case _ => before
  }

  function Get(items: Items, key: Key): Option<Item> { if key in items then Some(items[key]) else None }

  function Set(items: Items, key: Key, item: Option<Item>): Items {
    if item.Some? then items[key := item.value] else items - {key}
  }

  // Decides and applies one part after another. InMemoryRDFTripleStoreTable decides them
  // all first, and then applies them, which InTurnIsAtOnce shows to be the same.
  function ApplyInTurn(items: Items, parts: seq<Part>): Result
    decreases |parts|
  {
    if |parts| == 0 then Applied(items)
    else
      var effect := Decide(At(items, parts[0].key), parts[0].request);
      if effect.Conflict? then ConflictError
      else if effect.Invalid? then InvalidError
      else ApplyInTurn(Set(items, parts[0].key, After(Get(items, parts[0].key), parts[0], effect)), parts[1..])
  }

  predicate Distinct(parts: seq<Part>) { forall i, j | 0 <= i < j < |parts| :: parts[i].key != parts[j].key }

  function EffectOn(items: Items, part: Part): Effect { Decide(At(items, part.key), part.request) }

  predicate Succeeds(items: Items, parts: seq<Part>) {
    forall p <- parts :: !EffectOn(items, p).Conflict? && !EffectOn(items, p).Invalid?
  }

  // Every part is decided on the original items, and the others are left alone
  ghost predicate AppliedAtOnce(before: Items, parts: seq<Part>, after: Items) {
    && (forall p <- parts :: Get(after, p.key) == After(Get(before, p.key), p, EffectOn(before, p)))
    && (forall k: Key | (forall p <- parts :: p.key != k) :: Get(after, k) == Get(before, k))
  }

  lemma InTurnIsAtOnce(items: Items, parts: seq<Part>)
    requires Distinct(parts)
    ensures ApplyInTurn(items, parts).Applied? <==> Succeeds(items, parts)
    ensures ApplyInTurn(items, parts).Applied? ==> AppliedAtOnce(items, parts, ApplyInTurn(items, parts).items)
    decreases |parts|
  {
    if |parts| > 0 {
      var first, rest := parts[0], parts[1..];
      var effect := EffectOn(items, first);
      assert parts == [first] + rest;
      if !effect.Conflict? && !effect.Invalid? {
        var next := Set(items, first.key, After(Get(items, first.key), first, effect));
        forall p <- rest ensures p.key != first.key && EffectOn(next, p) == EffectOn(items, p) && Get(next, p.key) == Get(items, p.key) {
          var i :| 0 <= i < |rest| && rest[i] == p;
          assert parts[i + 1] == p;
        }
        InTurnIsAtOnce(next, rest);
        assert Succeeds(items, parts) <==> Succeeds(next, rest);
      }
    }
  }

  // Why an item may be in a request only once: a check after a delete fails, although
  // it holds on the items as they were
  lemma RepeatedItemsDiffer(k: Key, item: Item)
    ensures
      var items: Items := map[k := item];
      var any := Condition(None, None);
      var parts := [Part(k, Remove(any), item), Part(k, Check(any), item)];
      Succeeds(items, parts) && ApplyInTurn(items, parts).ConflictError?
  {
    var any := Condition(None, None);
    var items: Items := map[k := item];
    var parts := [Part(k, Remove(any), item), Part(k, Check(any), item)];
    assert ApplyInTurn(items, parts) == ApplyInTurn(items - {k}, parts[1..]);
  }

  // A version that has been read and then written with a condition cannot be written
  // again by another that read the same one. This is what stops lost updates.
  lemma StaleVersionIsRejected(stored: Stored, read: Version)
    requires stored.Present? && stored.version != Some(read)
    ensures forall r: Request |
      (r.Replace? || r.Remove? || r.SetEdges? || r.IncrementEdges? || r.Check?) && r.condition == Condition(Some(read.node), Some(read.edges))
      :: Decide(stored, r).Conflict?
  {
  }
}

module StorePages {
  import opened StoreDecision

  // Keys in order, each represented by its place among all possible keys. Reading
  // backward is the same with the order reversed.
  ghost predicate Sorted(keys: seq<int>) { forall i, j | 0 <= i < j < |keys| :: keys[i] < keys[j] }

  // What a store returns after a key: up to limit of the next ones, and whether there are more
  datatype Response = Response(keys: seq<int>, hasNext: bool)

  ghost predicate IsPage(keys: seq<int>, after: int, limit: nat, r: Response) {
    && Sorted(r.keys)
    && |r.keys| <= limit
    && (forall k <- r.keys :: k in keys && after < k)
    // Nothing is skipped
    && (forall k <- keys | after < k && (!r.hasNext || (|r.keys| > 0 && k <= r.keys[|r.keys| - 1])) :: k in r.keys)
    // It can be continued from its last item
    && (r.hasNext && limit > 0 ==> |r.keys| == limit)
    && (r.hasNext ==> exists k <- keys :: after < k && k !in r.keys)
  }

  // Finding where to start and applying GetPage gives a page
  lemma ForwardPage(keys: seq<int>, after: int, limit: nat, from: nat)
    requires Sorted(keys) && from <= |keys|
    requires forall i | 0 <= i < from :: keys[i] <= after
    requires forall i | from <= i < |keys| :: keys[i] > after
    ensures
      var p := GetPage(from, |keys|, limit, true);
      0 <= p.first <= p.first + p.count <= |keys| && IsPage(keys, after, limit, Response(keys[p.first..p.first + p.count], p.hasNext))
  {
    var p := GetPage(from, |keys|, limit, true);
    var r := keys[p.first..p.first + p.count];
    forall k <- keys | after < k && (!p.hasNext || (|r| > 0 && k <= r[|r| - 1])) ensures k in r {
      var i :| 0 <= i < |keys| && keys[i] == k;
      assert from <= i;
      if p.hasNext { assert i < p.first + p.count; }
      assert r[i - from] == k;
    }
    if p.hasNext {
      var k := keys[from + limit];
      forall i | 0 <= i < |r| ensures r[i] != k { assert r[i] == keys[from + i]; }
      assert after < k && k in keys && k !in r;
    }
  }

  function Reversed(keys: seq<int>): (r: seq<int>)
    ensures |r| == |keys| && forall i | 0 <= i < |r| :: r[i] == -keys[|keys| - 1 - i]
  {
    seq(|keys|, i requires 0 <= i < |keys| => -keys[|keys| - 1 - i])
  }

  // Position i of a page
  function Position(p: Page, forward: bool, i: nat): int { if forward then p.first + i else p.first - i }

  // Reading backward from the same index is reading the reversed one forward
  lemma BackwardPage(keys: seq<int>, limit: nat, to: nat)
    requires to <= |keys|
    ensures
      var back := GetPage(0, to, limit, false);
      var ahead := GetPage(|keys| - to, |keys|, limit, true);
      && back.count == ahead.count && back.hasNext == ahead.hasNext
      && forall i | 0 <= i < back.count ::
          && 0 <= Position(back, false, i) < |keys|
          && 0 <= Position(ahead, true, i) < |keys|
          && Reversed(keys)[Position(ahead, true, i)] == -keys[Position(back, false, i)]
  {
  }

  // Reads every page, continuing each from the last item of the one before. The keys
  // stored may be different each time.
  ghost predicate IsReading(stored: seq<seq<int>>, pages: seq<Response>, after: int, limit: nat) {
    && limit > 0
    && 0 < |pages| == |stored|
    && IsPage(stored[0], after, limit, pages[0])
    && (if |pages| == 1 then !pages[0].hasNext
        else pages[0].hasNext && IsReading(stored[1..], pages[1..], pages[0].keys[|pages[0].keys| - 1], limit))
  }

  function AllKeys(pages: seq<Response>): seq<int> {
    if |pages| == 0 then [] else pages[0].keys + AllKeys(pages[1..])
  }

  lemma EachItemIsReadOnce(stored: seq<seq<int>>, pages: seq<Response>, after: int, limit: nat)
    requires IsReading(stored, pages, after, limit)
    // In order, so none is repeated
    ensures Sorted(AllKeys(pages)) && forall k <- AllKeys(pages) :: after < k
    // None is missed that was there throughout
    ensures forall k: int | after < k && (forall s <- stored :: k in s) :: k in AllKeys(pages)
    decreases |pages|
  {
    if |pages| == 1 {
      assert AllKeys(pages) == pages[0].keys;
      assert stored[0] in stored;
    } else {
      var last := pages[0].keys[|pages[0].keys| - 1];
      EachItemIsReadOnce(stored[1..], pages[1..], last, limit);
      var first, rest := pages[0].keys, AllKeys(pages[1..]);
      assert last in first;
      assert AllKeys(pages) == first + rest;
      forall i, j | 0 <= i < j < |first + rest| ensures (first + rest)[i] < (first + rest)[j] {
        if i < |first| <= j {
          assert first[i] <= last;
          assert rest[j - |first|] in rest;
        }
      }
      forall k: int | after < k && (forall s <- stored :: k in s) ensures k in AllKeys(pages) {
        assert stored[0] in stored;
        if k > last {
          forall s <- stored[1..] ensures k in s { assert s in stored; }
          assert k in rest;
        } else {
          assert k in stored[0];
          assert k in first;
        }
      }
    }
  }
}

// AmazonDynamoDBRDFTripleStore reads until it has enough. DynamoDB may return fewer rows
// than were asked for, because of their size, and says that there may be more even if
// there are not. A row can be a lock on an item that does not exist, called a placeholder.
module StoreReads {
  import opened StoreDecision

  datatype Row = Real(key: int) | Placeholder(key: int)

  function RealRows(rows: seq<Row>): seq<Row> {
    if |rows| == 0 then [] else (if rows[0].Real? then [rows[0]] else []) + RealRows(rows[1..])
  }

  lemma RealRowsAppend(a: seq<Row>, b: seq<Row>)
    ensures RealRows(a + b) == RealRows(a) + RealRows(b)
  {
    if |a| == 0 { assert a + b == b; }
    else {
      assert (a + b)[1..] == a[1..] + b;
      RealRowsAppend(a[1..], b);
    }
  }

  // How many rows each response has, and whether it says that there may be more
  datatype Reply = Reply(count: nat, mayHaveMore: bool)

  // The replies DynamoDB can give for these rows, to a store that reads on as decided
  ghost predicate CanReply(rows: seq<Row>, found: nat, limit: nat, replies: seq<Reply>) {
    && |replies| > 0
    && replies[0].count <= |rows|
    && (!replies[0].mayHaveMore ==> replies[0].count == |rows|)
    && var next := found + |RealRows(rows[..replies[0].count])|;
      if ReadOn(next, limit, replies[0].mayHaveMore) then CanReply(rows[replies[0].count..], next, limit, replies[1..])
      else |replies| == 1
  }

  function Collect(rows: seq<Row>, replies: seq<Reply>): seq<Row> {
    if |replies| == 0 || replies[0].count > |rows| then []
    else RealRows(rows[..replies[0].count]) + Collect(rows[replies[0].count..], replies[1..])
  }

  ghost predicate Prefix(a: seq<Row>, b: seq<Row>) { |a| <= |b| && a == b[..|a|] }

  lemma ReadsEnough(rows: seq<Row>, found: nat, limit: nat, replies: seq<Reply>)
    requires CanReply(rows, found, limit, replies)
    ensures Prefix(Collect(rows, replies), RealRows(rows))
    ensures Collect(rows, replies) == RealRows(rows) || found + |Collect(rows, replies)| > limit
    decreases |replies|
  {
    var n := replies[0].count;
    var next := found + |RealRows(rows[..n])|;
    assert rows == rows[..n] + rows[n..];
    RealRowsAppend(rows[..n], rows[n..]);
    if ReadOn(next, limit, replies[0].mayHaveMore) {
      ReadsEnough(rows[n..], next, limit, replies[1..]);
    } else {
      assert replies[1..] == [];
      assert Collect(rows, replies) == RealRows(rows[..n]);
      if !replies[0].mayHaveMore { assert rows[n..] == []; }
    }
  }

  // So the first items up to the limit, and whether there are more, are those that would
  // be found if there were no placeholders and everything were read at once
  lemma PageIsExact(rows: seq<Row>, limit: nat, replies: seq<Reply>)
    requires CanReply(rows, 0, limit, replies)
    ensures
      var read := Collect(rows, replies);
      var existing := RealRows(rows);
      && (|read| > limit <==> |existing| > limit)
      && (if |read| > limit then read[..limit] else read) == (if |existing| > limit then existing[..limit] else existing)
  {
    ReadsEnough(rows, 0, limit, replies);
  }
}

// Asking DynamoDB again for what it left undone
module StoreRetries {
  import opened StoreDecision

  // It never asks again at once, and waits longer each time
  lemma EachWaitIsLonger(retry: nat)
    ensures 25 <= RetryMilliseconds(retry) < RetryMilliseconds(retry + 1)
  {
    if retry > 0 { EachWaitIsLonger(retry - 1); }
  }

  function TotalMilliseconds(retries: nat): nat {
    if retries == 0 then 0 else TotalMilliseconds(retries - 1) + RetryMilliseconds(retries - 1)
  }

  lemma Total(retries: nat)
    ensures TotalMilliseconds(retries) == RetryMilliseconds(retries) - 25
  {
  }

  // However long DynamoDB is busy, it gives up, having waited about 3 seconds
  lemma RetriesEnd(retries: nat)
    requires forall r: nat | r < retries :: RetryRest(r)
    ensures retries <= 7 && TotalMilliseconds(retries) <= 3175
  {
    if retries > 7 { assert !RetryRest(7); }
    Total(retries);
    NeverShorter(retries, 7);
    LastWait();
  }

  lemma NeverShorter(a: nat, b: nat)
    requires a <= b
    ensures RetryMilliseconds(a) <= RetryMilliseconds(b)
    decreases b - a
  {
    if a < b { NeverShorter(a, b - 1); }
  }

  lemma LastWait()
    ensures RetryMilliseconds(7) == 3200
  {
    assert RetryMilliseconds(1) == 50;
    assert RetryMilliseconds(3) == 200;
    assert RetryMilliseconds(5) == 800;
  }
}
