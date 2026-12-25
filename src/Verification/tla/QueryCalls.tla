----------------------------- MODULE QueryCalls -----------------------------
(* The requests that a query makes to the graph, and what it gives, while others change the graph. A query is a tree. Each *)
(* part of it gives its items a batch at a time, and only when the part above asks, so that no more is read than is       *)
(* needed. Queries.dfy proves which items a query gives if the graph does not change. GraphCalls.tla has what the graph   *)
(* does for each request.                                                                                                 *)
(* It is of GraphQueryExecutionService, QuerySources, GraphNodeFilterService, GraphEdgeFilterService, and the files that   *)
(* begin with Fluent.                                                                                                     *)
EXTENDS Integers, Sequences, FiniteSets
CONSTANTS
  Callers,
  InOf, OutOf,  \* Of each edge: the nodes at its ends
  NodeOfRow,    \* Of each row in a cursor: the node, which for the row of an edge is the one that it was found from
  EdgeOfRow,    \* Of each row in a cursor: the edge, if any
  RowOfNode,    \* Of each node: the row in a cursor that is made from its id alone
  Design

(* Design: "Fixed", or what must not be done. "KeepsMissing": an edge that is gone when it is read is not left out.       *)
(* "BelievesMore": if there are more rows, there are thought to be more items, although a filter could leave them all out. *)
(* "Repeats": a node at the end of two edges is given twice.                                                             *)
VARIABLE calls

(* What a call asks for:                                                                                                 *)
(*   [type |-> "nodes", ids, consistent]       each node, or that it is missing                                          *)
(*   [type |-> "version", id, version, consistent]                                                                       *)
(*   [type |-> "edges", keys, consistent]      each edge, or that it is missing                                          *)
(*   [type |-> "list", what, after, size, forward, consistent]          a page of nodes                                  *)
(*   [type |-> "keys", what, nodes, after, size, forward, consistent]   a page of the keys of the edges of some nodes, of *)
(*                                                                      which nodes has <<cur, key>>                      *)
(* The answers are [items |-> <<[cur, key, val]>>, more, end], where val is 0 for what is missing.                       *)
Item(cur, key, val) == [cur |-> cur, key |-> key, val |-> val]
Nothing == 0

(* A cursor is a tree, which is written as each part followed by how many are below it and then those. Parts are the      *)
(* rows, which are above zero, a mark, and which end of an edge or side of a zip.                                         *)
Mark == -1
Index(i) == -10 - i
IndexOf(cur) == -10 - cur[1]
HasIndex(cur) == cur # <<>> /\ cur[1] <= -10
RECURSIVE SizeAt(_, _), SizeOfAll(_, _, _)
SizeOfAll(cur, at, count) == IF count = 0 THEN 0 ELSE LET size == SizeAt(cur, at) IN size + SizeOfAll(cur, at + size, count - 1)
SizeAt(cur, at) == 2 + SizeOfAll(cur, at + 2, cur[at + 1])
Child(cur, i) == LET at == 3 + SizeOfAll(cur, 3, i - 1) IN SubSeq(cur, at, at + SizeAt(cur, at) - 1)
Above(part, cur) == <<part, 1>> \o cur

(* Where to start: after a cursor, or at it, which gives its own item again *)
Start(cur, isAt) == [cur |-> cur, isAt |-> isAt]
Beginning == Start(<<>>, FALSE)

ToSet(s) == {s[i] : i \in DOMAIN s}
RECURSIVE Filter(_, _)
Filter(s, keep) == IF s = <<>> THEN <<>> ELSE (IF Head(keep) THEN <<Head(s)>> ELSE <<>>) \o Filter(Tail(s), Tail(keep))
Map(s, f(_)) == [i \in DOMAIN s |-> f(s[i])]
Smaller(a, b) == IF a < b THEN a ELSE b

---------------------------------------------------------------------------
(* Whether an item matches a filter. The filter says which values fit, and then has parts, which are all begun at once.   *)
(* Each part has steps, done in turn until one fails:                                                                     *)
(*   [type |-> "edges", what, isIn, filter]  the nodes at the other end of the node's edges must match, and there must be one *)
(*   [type |-> "end", isIn, filter]          the node at that end of the edge must match                                  *)
(*   [type |-> "ask", filter]                a predicate reads the node again                                            *)
EdgesAtOnce == 25
Always == [any |-> TRUE, fits |-> {}, parts |-> <<>>]
Fits(filter, val) == filter.any \/ val \in filter.fits

RECURSIVE TestOf(_, _, _), Settled(_), Moved(_)
Verdict(isOk) == [at |-> "done", isOk |-> isOk]
NextStep(part) ==
  IF part.steps = <<>> THEN Verdict(TRUE)
  ELSE [part EXCEPT !.at = IF Head(part.steps).type = "edges" THEN "keys" ELSE "nodes", !.after = <<>>, !.isAny = FALSE,
          !.ids = LET step == Head(part.steps) IN
                  CASE step.type = "edges" -> <<>>
                    [] step.type = "end" -> <<IF step.isIn THEN InOf[part.key] ELSE OutOf[part.key]>>
                    [] step.type = "ask" -> <<part.key>>]
TestOf(filter, key, val) ==
  IF ~Fits(filter, val) THEN <<Verdict(FALSE)>>
  ELSE [i \in DOMAIN filter.parts |->
          NextStep([at |-> "new", steps |-> filter.parts[i], key |-> key, after |-> <<>>, isAny |-> FALSE, ids |-> <<>>, isMore |-> FALSE, tests |-> <<>>])]
IsTested(test) == \A i \in DOMAIN test : test[i].at = "done"
IsMatch(test) == \A i \in DOMAIN test : test[i].isOk
(* Once the other nodes have been tested *)
Moved(part) ==
  IF part.at # "tests" \/ \E i \in DOMAIN part.tests : ~IsTested(part.tests[i]) THEN part
  ELSE LET isAny == part.isAny \/ part.tests # <<>> IN
       IF \E i \in DOMAIN part.tests : ~IsMatch(part.tests[i]) THEN Verdict(FALSE)
       ELSE IF part.isMore THEN [part EXCEPT !.at = "keys", !.isAny = isAny]
       ELSE IF ~isAny THEN Verdict(FALSE)
       ELSE Moved(NextStep([part EXCEPT !.steps = Tail(@)]))
Settled(test) == [i \in DOMAIN test |-> Moved(test[i])]

(* What the parts of a test ask for, with the way to each *)
RECURSIVE AsksOfTest(_, _)
AsksOfTest(test, consistent) == UNION {
  LET part == test[i] IN
  CASE part.at = "keys" -> {<<<<i>>, [type |-> "keys", what |-> Head(part.steps).what, nodes |-> <<<<<<RowOfNode[part.key], 0>>, part.key>>>>, after |-> part.after, size |-> EdgesAtOnce,
                                      forward |-> TRUE, consistent |-> consistent]>>}
    [] part.at = "nodes" -> {<<<<i>>, [type |-> "nodes", ids |-> part.ids, consistent |-> consistent]>>}
    [] part.at = "tests" -> UNION {{<<<<i, j>> \o ask[1], ask[2]>> : ask \in AsksOfTest(part.tests[j], consistent)} : j \in DOMAIN part.tests}
    [] OTHER -> {} : i \in DOMAIN test}

RECURSIVE Told(_, _, _)
Told(test, way, answer) ==
  LET i == way[1]
      part == test[i]
      isThere == [j \in DOMAIN answer.items |-> answer.items[j].val # Nothing]
      new ==
        CASE part.at = "keys" -> [part EXCEPT !.at = "nodes", !.isMore = answer.more, !.after = answer.end,
                                    !.ids = [j \in DOMAIN answer.items |-> IF Head(part.steps).isIn THEN InOf[answer.items[j].key] ELSE OutOf[answer.items[j].key]]]
          [] part.at = "nodes" -> [part EXCEPT !.at = "tests", !.isMore = @ /\ Head(part.steps).type = "edges",
                                    !.tests = Map(Filter(answer.items, isThere), LAMBDA item : TestOf(Head(part.steps).filter, item.key, item.val))]
          [] part.at = "tests" -> [part EXCEPT !.tests[way[2]] = Told(@, SubSeq(way, 3, Len(way)), answer)]
  IN  Settled([test EXCEPT ![i] = new])

---------------------------------------------------------------------------
(* The parts of a query, of which the first is the outermost. Each has an op and the parts below it.                      *)
(*   one: a node or edge by its key          list: nodes by type or property     edges: the edges of the nodes below      *)
(*   ends: the nodes at the ends of the edges below, in the order of targets      where: those that match                  *)
(*   first, single: as they say              zip: from each of the two below in turn                                      *)
IsConnection(part) == part.op \in {"list", "edges", "ends", "where", "zip"} /\ ~(part.op = "ends" /\ part.isOne)
HasPage(part) == part.op \in {"list", "edges", "where", "zip"}
ParentOf(q, k) == CHOOSE p \in DOMAIN q : k \in ToSet(q[p].below)
(* Only a page is read backward, so what is first in a part of the query that is not the page is not the last             *)
RECURSIVE IsForward(_, _, _)
IsForward(q, k, forward) == forward \/ (k # 1 /\ (IsConnection(q[ParentOf(q, k)]) \/ IsForward(q, ParentOf(q, k), FALSE)))
BelowForward(q, k, forward) == IF IsConnection(q[k]) THEN forward ELSE IsForward(q, k, forward)
(* The page is that of the outermost part that has one. If that is for the edges of the nodes that are wanted, one more is *)
(* asked for, to know whether there is another page.                                                                      *)
RECURSIVE PageKey(_, _)
PageKey(q, k) == IF HasPage(q[k]) \/ q[k].below = <<>> THEN k ELSE PageKey(q, q[k].below[1])
SizeOf(call, k) ==
  LET size == IF call.q[k].isFiltered THEN call.filteredSize
              ELSE IF k # PageKey(call.q, 1) THEN call.innerSize
              ELSE IF k # 1 /\ IsConnection(call.q[1]) THEN call.size + 1 ELSE call.size
  IN  IF size < 1 THEN 1 ELSE size

(* Each part of a query has given what it was last asked for, or is running, or waits for an answer or for a part below   *)
NewPart(start) ==
  [at |-> "idle", pc |-> "start", start |-> start, forward |-> TRUE, after |-> <<>>, isMore |-> FALSE, isFirst |-> TRUE, seen |-> {},
   given |-> <<>>, isSure |-> FALSE, isEnded |-> FALSE, tests |-> <<>>, ids |-> <<>>, nodes |-> <<>>,
   sides |-> <<>>, ended |-> <<>>, last |-> <<>>, turn |-> 1]
Waits(p, pc) == [p EXCEPT !.at = "asks", !.pc = pc]
Gives(p, pc, items, isSure) == [p EXCEPT !.at = "gives", !.pc = pc, !.given = items, !.isSure = isSure]
Ends(p) == [p EXCEPT !.at = "ends", !.pc = "ended"]
Fails(p) == [p EXCEPT !.at = "fails", !.pc = "ended"]
Tests(p, items, filter) == [p EXCEPT !.at = "tests", !.pc = "tested", !.given = items, !.tests = Map(items, LAMBDA i : TestOf(filter, i.key, i.val))]

(* The part below has given a batch, or ended *)
Begins(call, k, starts) == [i \in DOMAIN call.s |->
  LET own == {j \in DOMAIN starts : call.q[k].below[j] = i} IN
  IF own = {} THEN call.s[i] ELSE [NewPart(starts[CHOOSE j \in own : TRUE]) EXCEPT !.forward = BelowForward(call.q, k, call.s[k].forward)]]
Asks(call, k, pc) == [call EXCEPT !.s = [i \in DOMAIN @ |->
  IF i = k THEN [@[i] EXCEPT !.at = "below", !.pc = pc] ELSE IF i = call.q[k].below[1] THEN [@[i] EXCEPT !.at = "runs"] ELSE @[i]]]
Set(call, k, p) == [call EXCEPT !.s[k] = p]
BeginBelow(call, k, start, pc) == Asks([call EXCEPT !.s = Begins(call, k, <<start>>)], k, pc)

(* An edge gives one node, or both. The cursor says which end it is for. *)
IsPassed(target, cursorTarget, forward, isAt) ==
  (target = cursorTarget /\ ~isAt) \/ (IF forward THEN target < cursorTarget ELSE target > cursorTarget)
RECURSIVE NewEnds(_, _)
NewEnds(ends, seen) ==
  IF ends = <<>> THEN <<>>
  ELSE IF Head(ends).id \in seen /\ Design # "Repeats" THEN NewEnds(Tail(ends), seen)
  ELSE <<Head(ends)>> \o NewEnds(Tail(ends), seen \cup {Head(ends).id})
(* from has the edge to go on from, if any *)
RECURSIVE EndsOf(_, _, _, _)
EndsOf(edges, targets, forward, from) ==
  IF edges = <<>> THEN <<>>
  ELSE LET order == IF forward THEN targets ELSE [i \in DOMAIN targets |-> targets[Len(targets) + 1 - i]]
           ends == [i \in DOMAIN order |-> [id |-> IF order[i] = 1 THEN InOf[Head(edges).key] ELSE OutOf[Head(edges).key], index |-> order[i] - 1, edge |-> Head(edges)]]
       IN  Filter(ends, [i \in DOMAIN ends |-> Head(edges).cur # from.cur \/ ~IsPassed(ends[i].index, from.target, forward, from.isAt)])
             \o EndsOf(Tail(edges), targets, forward, from)

(* Whose turn it is in a zip *)
Other(side) == 3 - side
SideOf(p, side) == IF p.sides[side] # <<>> THEN "has" ELSE IF p.ended[side] THEN "ended" ELSE "unread"
TakeFrom(p) ==
  IF SideOf(p, p.turn) = "has" THEN p.turn
  ELSE IF SideOf(p, p.turn) = "ended" /\ SideOf(p, Other(p.turn)) = "has" THEN Other(p.turn) ELSE 0
ZipCursor(p, side) == LET below(i) == IF p.last[i] = <<>> THEN <<Mark, 0>> ELSE p.last[i] IN <<Index(side - 1), 2>> \o below(1) \o below(2)
RECURSIVE Zipped(_)
Zipped(p) ==
  LET side == TakeFrom(p) IN
  IF side = 0 THEN p
  ELSE LET item == Head(p.sides[side])
           taken == [p EXCEPT !.sides[side] = Tail(@), !.last[side] = item.cur, !.turn = Other(side)]
       IN  Zipped(IF item.key \in p.seen THEN taken ELSE [taken EXCEPT !.seen = @ \cup {item.key}, !.given = Append(@, [item EXCEPT !.cur = ZipCursor(taken, side)])])
ZipStart(start, i) ==
  IF start.cur = <<>> THEN start
  ELSE IF i > start.cur[2] \/ Child(start.cur, i) = <<Mark, 0>> THEN Beginning
  ELSE Start(Child(start.cur, i), i = IndexOf(start.cur) + 1 /\ start.isAt)

(* One step of a part that is running, which is not seen from outside *)
Run(call, k) ==
  LET p == call.s[k]
      part == call.q[k]
      start == p.start
      hasCursor == start.cur # <<>>
      below == call.s[part.below[1]]
      isEmpty == below.given = <<>>
      set(new) == Set(call, k, new)
      ask(pc) == set(Waits(p, pc))
      next(pc) == Asks(call, k, pc)
  IN
  IF p.pc = "ended" THEN set(Ends(p))
  ELSE CASE part.op = "one" ->
         IF p.pc = "start" /\ (~hasCursor \/ start.isAt) THEN ask("one") ELSE set(Ends(p))
    [] part.op \in {"first", "single"} /\ p.pc = "start" -> BeginBelow(call, k, start, "below")
    [] part.op = "first" ->
         IF p.isEnded THEN set(Ends(p)) ELSE IF isEmpty THEN next("below") ELSE set(Gives(p, "ended", <<below.given[1]>>, FALSE))
    [] part.op = "single" ->
         LET all == IF p.isEnded THEN p.nodes ELSE p.nodes \o below.given IN
         IF Len(all) > 1 THEN set(Fails(p))
         ELSE IF ~p.isEnded THEN Asks(set([p EXCEPT !.nodes = all]), k, "below")
         ELSE IF all = <<>> THEN set(Ends(p)) ELSE set(Gives(p, "ended", all, FALSE))
    [] part.op = "list" ->
         (CASE p.pc = "start" -> IF hasCursor /\ start.isAt THEN ask("again") ELSE set([p EXCEPT !.pc = "read", !.after = start.cur])
            [] p.pc = "read" -> ask("page")
            [] p.pc = "tested" -> set(Gives(p, IF p.isMore THEN "read" ELSE "ended", p.given, p.isMore /\ (~part.isFiltered \/ Design = "BelievesMore"))))
    [] part.op = "edges" ->
         (CASE p.pc = "start" -> IF hasCursor /\ start.isAt THEN ask("again") ELSE set([p EXCEPT !.pc = "nodes"])
            [] p.pc = "nodes" -> BeginBelow(call, k, IF hasCursor THEN Start(Child(start.cur, 1), TRUE) ELSE Beginning, "below")
            [] p.pc = "below" ->
                 IF p.isEnded THEN set(Ends(p)) ELSE IF isEmpty THEN next("below")
                 ELSE set([p EXCEPT !.pc = "read", !.nodes = below.given, !.isFirst = FALSE,
                             !.after = IF hasCursor /\ p.isFirst /\ below.given[1].key = NodeOfRow[start.cur[1]] THEN start.cur ELSE <<>>])
            [] p.pc = "read" -> ask("keys")
            [] p.pc = "tested" -> set(Gives(p, IF p.isMore THEN "read" ELSE "more", p.given, p.isMore /\ (~part.isFiltered \/ Design = "BelievesMore")))
            [] p.pc = "more" -> next("below"))
    [] part.op = "ends" ->
         LET isBoth == Len(part.targets) > 1
             isIndexed == isBoth /\ HasIndex(start.cur)
             cursorTarget == IF isIndexed THEN IndexOf(start.cur) ELSE Len(part.targets) - 1
             cur == IF isIndexed THEN Child(start.cur, 1) ELSE start.cur
             isAgain == start.isAt \/ cursorTarget # (IF p.forward THEN Len(part.targets) - 1 ELSE 0)
             childStart == IF hasCursor /\ isBoth THEN Start(cur, isAgain) ELSE start
             from == [cur |-> IF isBoth THEN cur ELSE <<>>, target |-> cursorTarget, isAt |-> start.isAt]
             ends == NewEnds(EndsOf(below.given, part.targets, p.forward, from), p.seen)
         IN
         (CASE p.pc = "start" -> BeginBelow(call, k, childStart, "below")
            [] p.pc = "below" ->
                 IF p.isEnded THEN set(Ends(p)) ELSE IF ends = <<>> THEN next("below")
                 ELSE set(Waits([p EXCEPT !.nodes = ends, !.seen = @ \cup {ends[i].id : i \in DOMAIN ends}], "ends"))
            [] p.pc = "tested" -> set(Gives(p, "more", p.given, FALSE))
            [] p.pc = "more" -> next("below"))
    [] part.op = "where" ->
         (CASE p.pc = "start" -> BeginBelow(call, k, IF hasCursor THEN Start(Child(start.cur, 1), start.isAt) ELSE start, "below")
            [] p.pc = "below" -> IF p.isEnded THEN set(Ends(p)) ELSE set([Tests(p, below.given, part.filter) EXCEPT !.isMore = below.isSure])
            [] p.pc = "tested" -> set(Gives(p, "more", Map(p.given, LAMBDA i : [i EXCEPT !.cur = Above(Mark, @)]), p.isMore /\ Design = "BelievesMore"))
            [] p.pc = "more" -> next("below"))
    [] part.op = "zip" ->
         (CASE p.pc = "start" ->
                 IF ~p.forward THEN set(Fails(p))
                 ELSE LET starts == [i \in 1..2 |-> ZipStart(start, i)]
                          turn == IF ~hasCursor THEN 1 ELSE IF start.isAt THEN IndexOf(start.cur) + 1 ELSE Other(IndexOf(start.cur) + 1)
                      IN  Set([call EXCEPT !.s = Begins(call, k, starts)], k,
                              [p EXCEPT !.pc = "turns", !.turn = turn, !.sides = <<<<>>, <<>>>>, !.ended = <<FALSE, FALSE>>, !.last = <<starts[1].cur, starts[2].cur>>])
            [] p.pc = "turns" ->
                 LET z == Zipped([p EXCEPT !.given = <<>>]) IN
                 IF z.given # <<>> THEN set(Gives(z, "turns", z.given, FALSE))
                 ELSE IF \A i \in 1..2 : SideOf(z, i) = "ended" THEN set(Ends(z))
                 \* Both sides are asked at once
                 ELSE [call EXCEPT !.s = [i \in DOMAIN @ |-> IF i = k THEN [z EXCEPT !.at = "below"]
                         ELSE IF \E j \in 1..2 : part.below[j] = i /\ SideOf(z, j) = "unread" THEN [@[i] EXCEPT !.at = "runs"] ELSE @[i]]])

(* What was given goes to the part above. A zip waits for both of its sides, and a side is asked again if it gave nothing. *)
Deliver(call, k) ==
  LET p == call.s[k]
      above == ParentOf(call.q, k)
      to == call.s[above]
      idle(at) == [call EXCEPT !.s[k].at = at]
  IN  IF call.q[above].op # "zip"
      THEN IF p.at = "fails" THEN [idle("failed") EXCEPT !.s[above] = Fails(to)]
           ELSE [idle("idle") EXCEPT !.s[above].at = "runs", !.s[above].isEnded = p.at = "ends"]
      ELSE LET side == IF call.q[above].below[1] = k THEN 1 ELSE 2
               other == call.s[call.q[above].below[Other(side)]]
               isLast == other.at \notin {"runs", "asks", "tests", "below", "gives", "ends", "fails"}
               new == IF p.at = "fails" THEN to ELSE [to EXCEPT !.sides[side] = IF p.at = "gives" THEN p.given ELSE @, !.ended[side] = p.at = "ends"]
           IN  IF p.at = "gives" /\ p.given = <<>> THEN idle("runs")
               ELSE [idle(IF p.at = "fails" THEN "failed" ELSE "idle") EXCEPT !.s[above] =
                       IF ~isLast THEN new ELSE IF p.at = "fails" \/ other.at = "failed" THEN Fails(new) ELSE [new EXCEPT !.at = "runs"]]

(* What the outermost part gives makes the page, until it is full and it is known whether there are more *)
Finish(call) ==
  LET p == call.s[1]
      isEnded == p.at = "ends"
      found == IF isEnded THEN call.found ELSE call.found \o p.given
      count == Len(found)
      readOn(new) == [new EXCEPT !.s[1].at = "runs"]
      done(outcome, items, more) == [call EXCEPT !.at = outcome, !.found = items, !.isMore = more, !.s[1].at = "idle"]
  IN  IF p.at = "fails" THEN done("failed", <<>>, FALSE)
      ELSE IF ~IsConnection(call.q[1])
      THEN IF found # <<>> THEN done("found", <<found[1]>>, FALSE)
           ELSE IF ~isEnded THEN readOn(call) ELSE IF call.isNeeded THEN done("failed", <<>>, FALSE) ELSE done("found", <<>>, FALSE)
      ELSE IF count > call.size THEN done("found", SubSeq(found, 1, call.size), TRUE)
      ELSE IF isEnded THEN done("found", found, FALSE)
      ELSE IF count = call.size /\ p.isSure THEN done("found", found, TRUE)
      ELSE readOn([call EXCEPT !.found = found])

(* All that happens until every part waits for an answer *)
RECURSIVE Settle(_)
Settle(call) ==
  LET gives == {k \in DOMAIN call.s : call.s[k].at \in {"gives", "ends", "fails"}}
      runs == {k \in DOMAIN call.s : call.s[k].at = "runs"}
      tested == {k \in DOMAIN call.s : call.s[k].at = "tests" /\ \A i \in DOMAIN call.s[k].tests : IsTested(call.s[k].tests[i])}
  IN  IF gives # {} THEN LET k == CHOOSE k \in gives : TRUE IN Settle(IF k = 1 THEN Finish(call) ELSE Deliver(call, k))
      ELSE IF tested # {}
      THEN LET k == CHOOSE k \in tested : TRUE
               p == call.s[k]
           IN  Settle(Set(call, k, [p EXCEPT !.at = "runs", !.tests = <<>>, !.given = Filter(@, [i \in DOMAIN p.tests |-> IsMatch(p.tests[i])])]))
      ELSE IF runs # {} THEN Settle(Run(call, CHOOSE k \in runs : TRUE))
      ELSE call

---------------------------------------------------------------------------
(* What a call is waiting for, each with the way to it *)
AskOf(call, k) ==
  LET p == call.s[k]
      part == call.q[k]
      nodes(ids) == [type |-> "nodes", ids |-> ids, consistent |-> call.consistent]
      edges(keys) == [type |-> "edges", keys |-> keys, consistent |-> call.consistent]
  IN  CASE p.pc = "one" -> (CASE part.type = "node" -> nodes(<<part.key>>)
                              [] part.type = "version" -> [type |-> "version", id |-> part.key, version |-> part.version, consistent |-> call.consistent]
                              [] part.type = "edge" -> edges(<<part.key>>))
        [] p.pc = "again" -> IF part.op = "list" THEN nodes(<<NodeOfRow[p.start.cur[1]]>>) ELSE edges(<<EdgeOfRow[p.start.cur[1]]>>)
        [] p.pc = "page" -> [type |-> "list", what |-> part.what, after |-> p.after, size |-> SizeOf(call, k), forward |-> p.forward, consistent |-> call.consistent]
        [] p.pc = "keys" -> [type |-> "keys", what |-> part.what, nodes |-> Map(p.nodes, LAMBDA n : <<n.cur, n.key>>), after |-> p.after, size |-> SizeOf(call, k),
                             forward |-> p.forward, consistent |-> call.consistent]
        [] p.pc = "found" -> edges(Map(p.ids, LAMBDA e : e.key))
        [] p.pc = "ends" -> nodes(Map(p.nodes, LAMBDA e : e.id))
AsksOf(call) == UNION {
  LET p == call.s[k] IN
  CASE p.at = "asks" -> {<<<<k>>, AskOf(call, k)>>}
    [] p.at = "tests" -> UNION {{<<<<k, i>> \o ask[1], ask[2]>> : ask \in AsksOfTest(p.tests[i], call.consistent)} : i \in DOMAIN p.tests}
    [] OTHER -> {} : k \in DOMAIN call.s}

(* The answer to one of them *)
Answered(call, way, answer) ==
  LET k == way[1]
      p == call.s[k]
      part == call.q[k]
      item == answer.items[1]
      isThere == [i \in DOMAIN answer.items |-> answer.items[i].val # Nothing]
      own(i) == answer.items[i]
      new ==
        IF p.at = "tests" THEN [p EXCEPT !.tests[way[2]] = Told(@, SubSeq(way, 3, Len(way)), answer)]
        ELSE CASE p.pc = "one" -> IF item.val # Nothing THEN Gives(p, "ended", <<item>>, FALSE) ELSE IF part.isNeeded THEN Fails(p) ELSE Ends(p)
               [] p.pc = "again" ->
                    LET then == [p EXCEPT !.after = IF part.op = "list" THEN p.start.cur ELSE @, !.pc = IF part.op = "list" THEN "read" ELSE "nodes"] IN
                    IF item.val # Nothing THEN Gives(then, then.pc, <<[item EXCEPT !.cur = p.start.cur]>>, FALSE) ELSE [then EXCEPT !.at = "runs"]
               [] p.pc = "page" -> [Tests(p, answer.items, part.filter) EXCEPT !.isMore = answer.more, !.after = answer.end]
               [] p.pc = "keys" ->
                    \* Nothing is asked for if there are none. The nodes are needed again for the next page.
                    LET read == [p EXCEPT !.isMore = answer.more, !.after = answer.end, !.ids = answer.items] IN
                    IF answer.items = <<>> THEN Tests(read, <<>>, part.filter) ELSE Waits(read, "found")
               [] p.pc = "found" ->
                    LET all == [i \in DOMAIN answer.items |-> [own(i) EXCEPT !.cur = p.ids[i].cur]] IN
                    Tests(p, IF Design = "KeepsMissing" THEN all ELSE Filter(all, isThere), part.filter)
               [] p.pc = "ends" ->
                    LET all == [i \in DOMAIN answer.items |-> [own(i) EXCEPT !.cur = IF Len(part.targets) = 1 THEN p.nodes[i].edge.cur ELSE Above(Index(p.nodes[i].index), p.nodes[i].edge.cur)]] IN
                    Tests(p, Filter(all, isThere), part.filter)
  IN  Settle(Set(call, k, new))

---------------------------------------------------------------------------
Idle == [at |-> "idle"]
Init == calls = [c \in Callers |-> Idle]

(* size, after and forward are of the page. If isNeeded, it fails if there is nothing. *)
Begin(c, query, size, after, forward, innerSize, filteredSize, consistent, isNeeded) ==
  /\ calls[c].at = "idle"
  /\ LET parts == [k \in DOMAIN query |-> [NewPart(Start(after, FALSE)) EXCEPT !.forward = forward]] IN
     calls' = [calls EXCEPT ![c] = Settle(
       [at |-> "asking", q |-> query, s |-> [parts EXCEPT ![1].at = "runs"], size |-> size, innerSize |-> innerSize, filteredSize |-> filteredSize,
        consistent |-> consistent, isNeeded |-> isNeeded, found |-> <<>>, isMore |-> FALSE])]
Answer(c, request, answer) ==
  /\ calls[c].at = "asking"
  /\ \E ask \in AsksOf(calls[c]) : ask[2] = request /\ calls' = [calls EXCEPT ![c] = Answered(calls[c], ask[1], answer)]

(* A put, a clear or housekeeping is passed on, once and as it is *)
BeginPassing(c, what) == calls[c].at = "idle" /\ calls' = [calls EXCEPT ![c] = [at |-> "passing", what |-> what]]
Pass(c, isOk) == calls[c].at = "passing" /\ calls' = [calls EXCEPT ![c].at = IF isOk THEN "passed" ELSE "refused"]
Return(c) == calls[c].at \in {"found", "failed", "passed", "refused"} /\ calls' = [calls EXCEPT ![c] = Idle]
=============================================================================
