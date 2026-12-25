include "LockDecision.dfy"

// What a store of RDF triples does: the effect of a write on an item, which items
// are on a page, and when to ask DynamoDB for more.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// InMemoryRDFTripleStoreTable, AmazonDynamoDBRDFTripleStore and AmazonDynamoDBClientExtensions call.
// StoreContract.dfy proves what follows from it.
module StoreDecision {
  import opened LockDecision

  // VersionDetail and VersionDetailCondition in the C#
  datatype Version = Version(node: int, edges: int)
  datatype Condition = Condition(node: Option<int>, edges: Option<int>)

  datatype Stored = Missing | Present(version: Option<Version>)

  datatype Request =
    | Add
    | Replace(condition: Condition)
    | Remove(condition: Condition)
    | RemoveIfPresent                 // without a transaction
    | SetEdges(condition: Condition, edges: int)
    | IncrementEdges(condition: Condition)
    | Check(condition: Condition)

  datatype Effect =
    | Conflict                        // the C# throws GraphlessDBConcurrencyException
    | Invalid                         // the C# throws GraphlessDBOperationException
    | Keep
    | WriteItem                       // the item in the request
    | WriteEdges(edges: int)
    | DeleteItem

  predicate Holds(c: Condition, version: Option<Version>) {
    && (c.node.Some? ==> version.Some? && version.value.node == c.node.value)
    && (c.edges.Some? ==> version.Some? && version.value.edges == c.edges.value)
  }

  function Decide(stored: Stored, request: Request): Effect {
    if request.RemoveIfPresent? then (if stored.Missing? then Keep else DeleteItem)
    else if request.Add? then (if stored.Missing? then WriteItem else Conflict)
    else if stored.Missing? || !Holds(request.condition, stored.version) then Conflict
    else match request
      case Replace(_) => WriteItem
      case Remove(_) => DeleteItem
      case Check(_) => Keep
      case SetEdges(_, edges) => if stored.version.None? then Invalid else WriteEdges(edges)
      case IncrementEdges(_) => if stored.version.None? then Invalid else WriteEdges(stored.version.value.edges + 1)
  }

  // The first position in a sorted index that is not before what is looked for
  method Find(count: nat, isBefore: nat -> bool) returns (position: nat)
    requires forall i, j | 0 <= i < j < count :: isBefore(j) ==> isBefore(i)
    ensures position <= count
    ensures forall i | 0 <= i < position :: isBefore(i)
    ensures forall i | position <= i < count :: !isBefore(i)
  {
    var low: nat, high: nat := 0, count;
    while low < high
      invariant low <= high <= count
      invariant forall i | 0 <= i < low :: isBefore(i)
      invariant forall i | high <= i < count :: !isBefore(i)
    {
      var middle: nat := (low + high) / 2;
      if isBefore(middle) { low := middle + 1; } else { high := middle; }
    }
    position := low;
  }

  // The positions first, first + 1... if reading forward, or else first, first - 1...
  datatype Page = Page(first: int, count: nat, hasNext: bool)

  // A page of the items that are wanted, which are those from one position up to another
  function GetPage(from: nat, to: nat, limit: nat, forward: bool): Page
    requires from <= to
  {
    Page(if forward then from else to - 1, if to - from <= limit then to - from else limit, to - from > limit)
  }

  // Whether to read on, having found some items. One more than the limit shows that
  // there is another page.
  predicate ReadOn(found: nat, limit: nat, mayHaveMore: bool) { mayHaveMore && found <= limit }

  // DynamoDB can leave part of a batch undone, for example if it is busy. Whether to ask for the rest again, and
  // how long to wait first. Retries are numbered from 0.
  predicate RetryRest(retry: nat) { retry < 7 }

  function RetryMilliseconds(retry: nat): nat {
    if retry == 0 then 25 else 2 * RetryMilliseconds(retry - 1)
  }
}
