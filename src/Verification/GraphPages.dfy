include "GraphDecision.dfy"
include "StoreContract.dfy"

// Proves that reading pages of nodes or edges gives each one once and in order, though
// each page is made from several queries: one for each partition, each value looked for,
// each direction of an edge, or each node whose edges are wanted.
//
// Every result has a key, and the cursor is the key of the last result of a page. As in
// StoreContract.dfy a key is represented by its place among all possible keys, and
// reading backward is the same with the order reversed.
module GraphPages {
  import opened StoreDecision
  import opened StorePages
  import opened GraphDecision

  // What was read for one query, in one or more parts. It can go past the limit, if some
  // of what was read did not match the filter.
  ghost predicate IsRead(keys: seq<int>, after: int, limit: nat, r: Response) {
    && Sorted(r.keys)
    && (forall k <- r.keys :: k in keys && after < k)
    && (forall k <- keys | after < k && ((!r.hasNext && |r.keys| <= limit) || (|r.keys| > 0 && k <= r.keys[|r.keys| - 1])) :: k in r.keys)
    && (r.hasNext ==> |r.keys| >= limit && exists k <- keys :: after < k && k !in r.keys)
  }

  // What the store returns is that
  lemma PageIsRead(keys: seq<int>, after: int, limit: nat, r: Response)
    requires limit > 0 && IsPage(keys, after, limit, r)
    ensures IsRead(keys, after, limit, r)
  {}

  ghost predicate InAny(queries: seq<seq<int>>, k: int) { exists q <- queries :: k in q }

  predicate AnyHasMore(results: seq<Response>) { exists r <- results :: r.hasNext }

  // RDFTripleGraphQueryService sorts everything that was read, leaves out repeats, and
  // takes the first ones
  ghost predicate IsMerged(results: seq<Response>, all: seq<int>) {
    && Sorted(all)
    && forall k :: k in all <==> exists r <- results :: k in r.keys
  }

  // The result is a page of everything that the queries look for
  lemma MergedPage(queries: seq<seq<int>>, wanted: seq<int>, results: seq<Response>, all: seq<int>, after: int, limit: nat)
    requires limit > 0 && |queries| == |results|
    requires forall i | 0 <= i < |queries| :: IsRead(queries[i], after, limit, results[i])
    requires IsMerged(results, all)
    requires forall k :: k in wanted <==> InAny(queries, k)
    ensures
      var page := if |all| > limit then all[..limit] else all;
      IsPage(wanted, after, limit, Response(page, HasMore(|all|, limit, AnyHasMore(results))))
  {
    var page := if |all| > limit then all[..limit] else all;
    var more := HasMore(|all|, limit, AnyHasMore(results));
    forall k <- all ensures k in wanted && after < k {
      var r :| r in results && k in r.keys;
      var i :| 0 <= i < |results| && results[i] == r;
      assert queries[i] in queries;
    }
    // Reading fewer than the limit from a query means that it was all read
    forall i | 0 <= i < |results| && results[i].hasNext ensures |all| >= limit {
      SortedSubset(results[i].keys, all);
    }
    forall k <- wanted | after < k && (!more || (|page| > 0 && k <= page[|page| - 1])) ensures k in page {
      var q :| q in queries && k in q;
      var i :| 0 <= i < |queries| && queries[i] == q;
      var r := results[i];
      assert IsRead(queries[i], after, limit, r) && r in results;
      if k !in r.keys {
        // Then the query returned at least limit keys, all before k
        assert forall x <- r.keys :: x in all;
        SortedSubset(r.keys, all);
        assert |r.keys| >= limit;
        assert more && |page| == limit;
        AtLeast(r.keys, all, k, page);
        assert false;
      }
      assert k in all;
    }
    var result := Response(page, more);
    assert Sorted(result.keys) && |result.keys| <= limit;
    assert forall k <- result.keys :: k in wanted && after < k;
    assert forall k <- wanted | after < k && (!result.hasNext || (|result.keys| > 0 && k <= result.keys[|result.keys| - 1])) :: k in result.keys;
    if more {
      if |all| > limit {
        var k := all[limit];
        assert k in all && k in wanted && after < k;
        forall x <- page ensures x != k {
          var i :| 0 <= i < |page| && page[i] == x;
          assert all[i] == x;
        }
        assert exists k <- wanted :: after < k && k !in page;
      } else {
        var r :| r in results && r.hasNext;
        var i :| 0 <= i < |results| && results[i] == r;
        var k :| k in queries[i] && after < k && k !in r.keys;
        assert queries[i] in queries && k in wanted;
        assert |r.keys| >= limit >= |all|;
        SortedSubset(r.keys, all);
        SameIfAsLong(r.keys, all);
        assert k !in page;
      }
    }
  }

  function Elements(s: seq<int>): set<int> { set k <- s }

  lemma SortedSize(s: seq<int>)
    requires Sorted(s)
    ensures |Elements(s)| == |s|
  {
    if |s| > 0 {
      SortedSize(s[..|s| - 1]);
      assert Elements(s) == Elements(s[..|s| - 1]) + {s[|s| - 1]};
      assert s[|s| - 1] !in s[..|s| - 1];
    }
  }

  lemma SortedSubset(a: seq<int>, b: seq<int>)
    requires Sorted(a) && Sorted(b) && forall k <- a :: k in b
    ensures |a| <= |b|
  {
    SortedSize(a); SortedSize(b);
    SubsetSize(Elements(a), Elements(b));
  }

  lemma SubsetSize(a: set<int>, b: set<int>)
    requires a <= b
    ensures |a| <= |b| && (|a| == |b| ==> a == b)
  {
    assert b == a + (b - a);
  }

  lemma SameIfAsLong(a: seq<int>, b: seq<int>)
    requires Sorted(a) && Sorted(b) && (forall k <- a :: k in b) && |a| >= |b|
    ensures forall k <- b :: k in a
  {
    SortedSize(a); SortedSize(b);
    SubsetSize(Elements(a), Elements(b));
    forall k <- b ensures k in a { assert k in Elements(b); }
  }

  // If a query returned a page's worth of keys that are all before k, then k is after the page
  lemma AtLeast(found: seq<int>, all: seq<int>, k: int, page: seq<int>)
    requires Sorted(found) && Sorted(all) && (forall x <- found :: x in all && x < k)
    requires |page| > 0 && |page| <= |all| && page == all[..|page|] && |found| >= |page| && k <= page[|page| - 1]
    ensures false
  {
    var before := page[..|page| - 1];
    forall x <- found ensures x in before {
      var i :| 0 <= i < |all| && all[i] == x;
      assert i < |page| - 1;
      assert before[i] == x;
    }
    SortedSubset(found, before);
  }

  // So reading every page gives each result once and in order, whatever is written
  // meanwhile, by the theorem for a store
  lemma EachResultIsReadOnce(wanted: seq<seq<int>>, pages: seq<Response>, after: int, limit: nat)
    requires IsReading(wanted, pages, after, limit)
    ensures Sorted(AllKeys(pages))
    ensures forall k: int | after < k && (forall w <- wanted :: k in w) :: k in AllKeys(pages)
  {
    EachItemIsReadOnce(wanted, pages, after, limit);
  }

  // A store accepts a start only if it is one of the keys that the query looks for, which
  // are those with a prefix: a range of them, as KeyText.PrefixIsARange proves.
  // Reading from where StartAfter says finds those after the cursor.
  lemma StartsInTheRightPlace(cursor: int, low: int, high: int, k: int, forward: bool)
    requires low <= high && low <= k < high
    ensures
      var start := StartAfter(low <= cursor < high, cursor < low, forward);
      && (start.AtTheEnd? ==> if forward then cursor < k else k < cursor)
      && (start.Nowhere? ==> if forward then k < cursor else cursor < k)
  {}

  // The start used to be kept for every query in the cursor. Those that had returned all
  // they had were not read again, which is wrong if the direction is reversed: here
  // everything before the cursor would be missed.
  lemma FinishedQueriesCannotBeSkipped()
    ensures
      var stored, cursor := [1, 2, 3], 3;
      && IsPage(stored, 0, 3, Response(stored, false))
      && !IsPage(Reversed(stored), -cursor, 3, Response([], false))
      && IsPage(Reversed(stored), -cursor, 3, Response([-2, -1], false))
  {
    assert Reversed([1, 2, 3]) == [-3, -2, -1];
    assert -2 in Reversed([1, 2, 3]);
  }
}
