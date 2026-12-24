// The choices made by the collections in GraphlessDB.Core: which edges a tree accepts, and when a
// batch is full.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which ImmutableTreeExtensions
// and EnumerableExtensions call. Trees.dfy proves what follows from it.
module CollectionDecision {

  datatype EdgeStep = AddEdge | NodeIsMissing | ChildHasAParent | MakesACycle

  // isBelowChild: the parent is the child itself, or somewhere below it
  function NextEdgeStep(isParentFound: bool, isChildFound: bool, hasParent: bool, isBelowChild: bool): EdgeStep {
    if !isParentFound || !isChildFound then NodeIsMissing
    else if hasParent then ChildHasAParent
    else if isBelowChild then MakesACycle
    else AddEdge
  }

  predicate IsBatchFull(count: int, size: int) {
    count >= size
  }
}
