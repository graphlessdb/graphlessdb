include "LockDecision.dfy"
include "StoreDecision.dfy"

// What the graph does with the store's rows: what a put writes for each node, how the
// rows for properties change, and where each query starts when reading a page.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// RDFTripleGraphQueryService and AmazonDynamoDBRDFTripleIntegrityChecker call. Graph.dfy and GraphPages.dfy prove what follows from it.
module GraphDecision {
  import opened LockDecision
  import opened StoreDecision

  datatype NodePut = NotPut | CreateNode | UpdateNode | DeleteNode

  datatype EdgePuts = NoEdgePuts | OnlyRemoves | SomeAdded

  // What was read before deleting a node
  datatype NodeRead = NodeRead(stored: Option<Version>, hasOtherEdges: bool)

  datatype NodeWrite =
    | NothingToWrite
    | Refused                                       // the C# throws GraphlessDBOperationException
    | OutOfDate                                     // the C# throws GraphlessDBConcurrencyException
    | AddNode
    | ReplaceNode(condition: Condition)
    | RemoveNode(condition: Condition)
    | SetEdgesVersion(condition: Condition, edges: int)
    | CountEdge
    | CheckNode(condition: Condition)

  // What to write to a node's own row
  //   version:       of the node that the caller gave, if any
  //   edgePuts:      the edges in the same request that start or end at the node
  //   isChecked:     the caller wants the node's edges to be as they were
  //   isUnprotected: the caller asked for no checks on the node's edges
  //   read:          only for deleting a node that is protected
  function DecideNode(put: NodePut, version: Version, edgePuts: EdgePuts, isChecked: bool, isUnprotected: bool, read: NodeRead): NodeWrite {
    var edges := if isChecked then Some(version.edges) else None;
    match put
    case CreateNode => if isChecked then Refused else AddNode
    case UpdateNode => ReplaceNode(Condition(Some(version.node - 1), edges))
    case DeleteNode =>
      if edgePuts.SomeAdded? then Refused
      else if isUnprotected then RemoveNode(Condition(Some(version.node - 1), edges))
      else if IsStale(version, isChecked, read.stored) then OutOfDate
      else if read.hasOtherEdges then Refused
      else RemoveNode(Condition(Some(version.node - 1), Some(read.stored.value.edges)))
    case NotPut =>
      if edgePuts.NoEdgePuts? then (if isChecked then CheckNode(Condition(Some(version.node), edges)) else NothingToWrite)
      else if isChecked then SetEdgesVersion(Condition(Some(version.node), edges), version.edges + 1)
      else if isUnprotected then CountEdge
      else Refused
  }

  // What a put does, which only the entity itself says. A new node has no version yet, and a new edge has not been updated.
  function NodePutOf(version: int, isDeleted: bool): NodePut {
    if version == 0 then CreateNode else if isDeleted then DeleteNode else UpdateNode
  }

  datatype EdgePut = EdgeIsNew | EdgeIsChanged | EdgeIsRemoved

  function EdgePutOf(isDeleted: bool, isAsCreated: bool): EdgePut {
    if isDeleted then EdgeIsRemoved else if isAsCreated then EdgeIsNew else EdgeIsChanged
  }

  // An edge that is updated or deleted must be there when its stamp is read, even if it is there by the time that it is
  // written. Rows from an earlier version of the library have no stamp, and then only have to be there.
  datatype StampRead = EdgeIsMissing | Unstamped | Stamped(version: Version)

  function EdgeCondition(read: StampRead): Option<Condition> {
    match read
    case EdgeIsMissing => None
    case Unstamped => Some(Condition(None, None))
    case Stamped(version) => Some(Condition(Some(version.node), Some(version.edges)))
  }

  // The rows for an edge's properties are among those of both of its nodes, which are read a page at a time until all of
  // those for one have been. The other node has the same ones, so any not yet found there are known.
  datatype NextRead = ReadBoth | ReadOthers | AllRead

  function NextRowsRead(inHasMore: bool, outHasMore: bool, anyUnknown: bool): NextRead {
    if inHasMore && outHasMore then ReadBoth
    else if (inHasMore || outHasMore) && anyUnknown then ReadOthers
    else AllRead
  }

  // How many edges of one type a node can have at one end, which is EdgeCardinality in the C#
  datatype Cardinality = ZeroOrOne | ZeroOrMany | One | OneOrMany

  datatype EdgeCount = Allowed | TooMany | TooFew

  function CheckEdgeCount(cardinality: Cardinality, count: nat): EdgeCount {
    if count == 0 && (cardinality.One? || cardinality.OneOrMany?) then TooFew
    else if count > 1 && (cardinality.One? || cardinality.ZeroOrOne?) then TooMany
    else Allowed
  }

  // The node has changed since the caller read it
  predicate IsStale(version: Version, isChecked: bool, stored: Option<Version>) {
    || stored.None?
    || stored.value.node != version.node - 1
    || (isChecked && stored.value.edges != version.edges)
  }

  datatype RowChange = KeepRow | AddRow | ReplaceRow | RemoveRow

  // How to make a row what it should be
  function ChangeRow(isStored: bool, isWanted: bool, isSame: bool): RowChange {
    if !isWanted then (if isStored then RemoveRow else KeepRow)
    else if !isStored then AddRow
    else if isSame then KeepRow
    else ReplaceRow
  }

  datatype Start = AtTheEnd | AtCursor | Nowhere

  // Where to start reading the keys with a prefix, to find those after the cursor.
  // The store accepts a start only if it has the prefix.
  function StartAfter(hasPrefix: bool, isBeforePrefix: bool, forward: bool): Start {
    if hasPrefix then AtCursor
    else if isBeforePrefix == forward then AtTheEnd
    else Nowhere
  }

  // Whether there is another page, having found some different keys
  predicate HasMore(found: nat, limit: nat, anyQueryHasMore: bool) { found > limit || anyQueryHasMore }

  // --- Pages ---

  datatype PageCheck = PageIsFine | BothCounts | NoCount | BothCursors | WrongCursor | NegativeCount

  // The first items are after a cursor, and the last are before one
  function CheckPage(hasFirst: bool, hasLast: bool, hasAfter: bool, hasBefore: bool, isNegative: bool): PageCheck {
    if hasFirst && hasLast then BothCounts
    else if !hasFirst && !hasLast then NoCount
    else if hasAfter && hasBefore then BothCursors
    else if (hasFirst && hasBefore) || (hasLast && hasAfter) then WrongCursor
    else if isNegative then NegativeCount
    else PageIsFine
  }

  datatype More = More(next: bool, previous: bool)

  // More was found in the direction being read, on top of what was known
  function AddMore(known: More, forward: bool, isMore: bool): More {
    More(known.next || (isMore && forward), known.previous || (isMore && !forward))
  }

  // The last items are read backwards, and so are those in descending order, unless both
  predicate ScansForward(takesLast: bool, isDescending: bool) { takesLast == isDescending }

  // --- Rows of an index, which can be out of date ---

  // Whether a node is returned for a row. The node either has it, or the row was in the table between two reads of the
  // node that found the same version. A node's rows only change with its version.
  predicate IsRowOfNode(isNodeThere: bool, hasRow: bool, isStored: bool, isSameVersion: bool) {
    isNodeThere && (hasRow || (isStored && isSameVersion))
  }

  // --- Properties ---

  // Whether a property has rows of its own. Some never do, such as when it was deleted.
  predicate HasRows(isReserved: bool, isQueryable: bool, hasValue: bool) { !isReserved && isQueryable && hasValue }
}
