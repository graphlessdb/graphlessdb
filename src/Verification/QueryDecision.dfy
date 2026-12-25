// The choices that a query makes while it reads: when a page is full and whether there is more,
// where to go on from a cursor, whose turn it is in a zip, and what a filter's comparisons mean.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which QuerySources,
// GraphQueryExecutionService and the filters call. Queries.dfy proves what follows from it.
module QueryDecision {

  datatype PageStep = ReadOn | PageDone(hasMore: bool)

  // count items have been read for a page of the given size
  //   isMoreKnown: the source is certain to have another item, without reading it
  //   isEnded:     the source has no more items
  function NextPageStep(count: int, size: int, isMoreKnown: bool, isEnded: bool): PageStep {
    if count > size then PageDone(true)
    else if isEnded then PageDone(false)
    else if count == size && isMoreKnown then PageDone(true)
    else ReadOn
  }

  // The store says whether it has more rows. A filter that is applied afterwards might leave all of them out.
  predicate IsMoreKnown(hasMoreRows: bool, isFilteredAfterwards: bool) {
    hasMoreRows && !isFilteredAfterwards
  }

  datatype SingleStep = ReadSingleOn | FoundNone | FoundOne | FoundTooMany

  function NextSingleStep(count: int, isEnded: bool): SingleStep {
    if count > 1 then FoundTooMany
    else if !isEnded then ReadSingleOn
    else if count == 1 then FoundOne
    else FoundNone
  }

  // An edge gives one node, or two if both of its ends are wanted. The cursor says which of them it is for.
  // Has this one been read?
  //   isAt: read the cursor's own node again, and not only those after it
  predicate IsTargetPassed(target: int, cursorTarget: int, forward: bool, isAt: bool) {
    || (target == cursorTarget && !isAt)
    || (if forward then target < cursorTarget else target > cursorTarget)
  }

  // Is there anything left to read from the cursor's own edge?
  predicate IsEdgeReadAgain(cursorTarget: int, targetCount: int, forward: bool, isAt: bool) {
    isAt || cursorTarget != (if forward then targetCount - 1 else 0)
  }

  // One of the two sides of a zip
  datatype ZipSide = HasItem | IsUnread | IsEnded

  datatype ZipStep = TakeFrom(side: int) | FillSides | ZipDone

  // The sides take turns, and once one has ended the rest comes from the other
  function NextZipStep(turn: int, first: ZipSide, second: ZipSide): ZipStep {
    var other := OtherSide(turn);
    var (ours, theirs) := if turn == 0 then (first, second) else (second, first);
    match ours
    case HasItem => TakeFrom(turn)
    case IsUnread => FillSides
    case IsEnded =>
      match theirs
      case HasItem => TakeFrom(other)
      case IsUnread => FillSides
      case IsEnded => ZipDone
  }

  function OtherSide(side: int): int {
    if side == 0 then 1 else 0
  }

  // The parts of a filter that compare. Below zero means that the value comes before the operand.
  predicate IsAtMost(comparison: int) { comparison <= 0 }
  predicate IsBelow(comparison: int) { comparison < 0 }
  predicate IsAtLeast(comparison: int) { comparison >= 0 }
  predicate IsAbove(comparison: int) { comparison > 0 }

  // What is done before each try of a mutation, which has taken some time already
  datatype MutationStep = TryMutation | ThrowLastError | ThrowMutationFailed | ThrowTimeout

  function NextMutationStep(isCancelled: bool, hasFailed: bool, time: int, maxTime: int): MutationStep {
    if isCancelled then (if hasFailed then ThrowLastError else ThrowMutationFailed)
    else if time > maxTime then ThrowTimeout
    else TryMutation
  }

  // How much to ask for at once. A page of nodes from edges needs one more, to know whether there is another page.
  function ReadSize(size: int, needsOneMore: bool, max: int): int
    requires 1 <= max
    ensures 1 <= ReadSize(size, needsOneMore, max) <= max
  {
    var wanted := if needsOneMore then size + 1 else size;
    if wanted < 1 then 1 else if wanted > max then max else wanted
  }
}
