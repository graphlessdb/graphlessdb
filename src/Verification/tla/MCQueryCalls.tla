---------------------------- MODULE MCQueryCalls ----------------------------
(* What there is to check of QueryCalls.tla with three nodes and three edges, which are removed, added and changed while   *)
(* they are read. A caller reads all pages of one of the queries.                                                         *)
EXTENDS QueryCalls
CONSTANTS Shapes, Sizes, MaxChanges
VARIABLES graph, seen, changes, pages

(* Nodes are 1 to 3, and edges 4 to 6. What there is of each is a number, and zero if it is missing.                      *)
Things == 1..6
FirstGraph == <<1, 1, 2, 1, 1, 1>>
EndsIn == [e \in 4..6 |-> CASE e = 4 -> 1 [] e = 5 -> 1 [] e = 6 -> 2]
EndsOut == [e \in 4..6 |-> CASE e = 4 -> 2 [] e = 5 -> 3 [] e = 6 -> 3]
(* The rows of nodes are 11 to 13. Those of edges are 20 with the edge if found from the node that it goes in to, and     *)
(* otherwise 30.                                                                                                          *)
Rows == (11..13) \cup (24..26) \cup (34..36)
RowNode == [r \in Rows |-> IF r < 20 THEN r - 10 ELSE IF r < 30 THEN EndsIn[r - 20] ELSE EndsOut[r - 30]]
RowEdge == [r \in Rows |-> IF r < 20 THEN 0 ELSE r % 10]
NodeRow == [n \in 1..3 |-> 10 + n]

---------------------------------------------------------------------------
(* The queries, each with the parts below after the part itself *)
(* A query has more fields than its op uses, so that all have the same *)
Part(op, below) == [op |-> op, below |-> below, isFiltered |-> FALSE, filter |-> Always, isOne |-> FALSE, what |-> "", targets |-> <<>>,
                    type |-> "node", key |-> 1, version |-> 0, isNeeded |-> FALSE]
Ones == [Always EXCEPT !.any = FALSE, !.fits = {1}]
With(part, filter) == [part EXCEPT !.isFiltered = TRUE, !.filter = filter]
Nodes == Part("list", <<>>)
Edges(what, below) == [Part("edges", <<below>>) EXCEPT !.what = what]
EndsBy(targets, below) == [Part("ends", <<below>>) EXCEPT !.targets = targets]
(* Those whose edges in to them all go out of nodes with the value 1 *)
ByEdges == [Always EXCEPT !.parts = <<<<[type |-> "edges", what |-> "in", isIn |-> FALSE, filter |-> Ones]>>>>]
ByEnds == [Always EXCEPT !.parts = <<<<[type |-> "end", isIn |-> TRUE, filter |-> Ones], [type |-> "end", isIn |-> FALSE, filter |-> Ones]>>>>]
ByAsking == [Always EXCEPT !.parts = <<<<[type |-> "ask", filter |-> Ones]>>>>]
QueryOf(shape) ==
  CASE shape = "list"      -> <<Nodes>>
    [] shape = "ones"      -> <<With(Nodes, Ones)>>
    [] shape = "byEdges"   -> <<With(Nodes, ByEdges)>>
    [] shape = "edges"     -> <<Edges("both", 2), Nodes>>
    [] shape = "byEnds"    -> <<With(Edges("in", 2), ByEnds), Nodes>>
    [] shape = "ends"      -> <<EndsBy(<<1, 2>>, 2), Edges("in", 3), Nodes>>
    [] shape = "where"     -> <<With(Part("where", <<2>>), ByAsking), Nodes>>
    [] shape = "zip"       -> <<Part("zip", <<2, 3>>), Nodes, EndsBy(<<2>>, 4), Edges("in", 5), Nodes>>
    [] shape = "first"     -> <<Edges("in", 2), Part("first", <<3>>), Nodes>>
    [] shape = "single"    -> <<Part("single", <<2>>), With(Nodes, Ones)>>
    [] shape = "one"       -> <<Part("one", <<>>)>>
Shape(q) == CHOOSE shape \in Shapes : QueryOf(shape) = q
IsPaged(shape) == shape \notin {"single", "one"}
CanBeBackward == {"list", "ones", "edges", "where", "byEnds"}

---------------------------------------------------------------------------
(* What the graph answers *)
RECURSIVE InOrder(_, _), Concat(_)
InOrder(rows, forward) ==
  IF rows = {} THEN <<>>
  ELSE LET r == CHOOSE r \in rows : \A o \in rows : IF forward THEN r <= o ELSE r >= o IN <<r>> \o InOrder(rows \ {r}, forward)
Concat(ss) == IF ss = <<>> THEN <<>> ELSE Head(ss) \o Concat(Tail(ss))
Take(items, size) == LET n == Smaller(size, Len(items)) IN
  [items |-> SubSeq(items, 1, n), more |-> Len(items) > size, end |-> IF n = 0 THEN <<>> ELSE items[n].cur]
RowsOfEdges(what, node) == {r \in 24..36 \cap Rows : RowNode[r] = node /\ graph[RowEdge[r]] # Nothing /\ (what = "both" \/ (what = "in") = (r < 30))}
IsAfter(r, cur, forward) == cur = <<>> \/ (IF forward THEN r > cur[1] ELSE r < cur[1])
ByKey(keys) == [items |-> [i \in DOMAIN keys |-> Item(<<>>, keys[i], graph[keys[i]])], more |-> FALSE, end |-> <<>>]
AnswerTo(ask) ==
  CASE ask.type = "nodes" -> ByKey(ask.ids)
    [] ask.type = "edges" -> ByKey(ask.keys)
    [] ask.type = "list" ->
         LET rows == InOrder({r \in 11..13 : graph[r - 10] # Nothing /\ IsAfter(r, ask.after, ask.forward)}, ask.forward) IN
         Take([i \in DOMAIN rows |-> Item(<<rows[i], 0>>, rows[i] - 10, graph[rows[i] - 10])], ask.size)
    [] ask.type = "keys" ->
         LET first == IF ask.after = <<>> THEN 1 ELSE CHOOSE i \in DOMAIN ask.nodes : ask.nodes[i][2] = RowNode[ask.after[1]]
             of(i) == LET rows == InOrder({r \in RowsOfEdges(ask.what, ask.nodes[i][2]) : i # first \/ IsAfter(r, ask.after, ask.forward)}, ask.forward)
                      IN  [j \in DOMAIN rows |-> Item(Above(rows[j], ask.nodes[i][1]), RowEdge[rows[j]], 1)]
         IN  Take(Concat([i \in 1..(Len(ask.nodes) + 1 - first) |-> of(first + i - 1)]), ask.size)

---------------------------------------------------------------------------
(* What a query gives if nothing changes, with nothing about how it is read *)
RECURSIVE Matches(_, _), All(_, _), Once(_)
Matches(filter, key) ==
  /\ Fits(filter, graph[key])
  /\ \A i \in DOMAIN filter.parts : \A j \in DOMAIN filter.parts[i] :
       LET step == filter.parts[i][j]
           others == CASE step.type = "edges" -> {IF step.isIn THEN InOf[RowEdge[r]] ELSE OutOf[RowEdge[r]] : r \in RowsOfEdges(step.what, key)}
                       [] step.type = "end" -> {IF step.isIn THEN InOf[key] ELSE OutOf[key]}
                       [] step.type = "ask" -> {key}
           there == {n \in others : graph[n] # Nothing}
       IN  there # {} /\ \A n \in there : Matches(step.filter, n)
Once(s) == IF s = <<>> THEN <<>> ELSE LET before == Once(SubSeq(s, 1, Len(s) - 1)) IN IF s[Len(s)] \in ToSet(before) THEN before ELSE Append(before, s[Len(s)])
All(q, k) ==
  LET part == q[k]
      below(i) == All(q, part.below[i])
      kept(keys) == IF part.isFiltered THEN SelectSeq(keys, LAMBDA key : Matches(part.filter, key)) ELSE keys
  IN  CASE part.op = "one" -> IF graph[part.key] = Nothing THEN <<>> ELSE <<part.key>>
        [] part.op = "list" -> kept(SelectSeq(<<1, 2, 3>>, LAMBDA n : graph[n] # Nothing))
        [] part.op = "edges" -> kept(LET nodes == below(1) IN
             Concat([i \in DOMAIN nodes |-> LET rows == InOrder(RowsOfEdges(part.what, nodes[i]), TRUE) IN [j \in DOMAIN rows |-> RowEdge[rows[j]]]]))
        [] part.op = "ends" -> LET edges == below(1) IN
             Once(SelectSeq(Concat([i \in DOMAIN edges |-> [j \in DOMAIN part.targets |-> IF part.targets[j] = 1 THEN InOf[edges[i]] ELSE OutOf[edges[i]]]]),
                            LAMBDA n : graph[n] # Nothing))
        [] part.op = "where" -> kept(below(1))
        [] part.op = "first" -> LET items == below(1) IN IF items = <<>> THEN <<>> ELSE <<items[1]>>
        [] part.op = "single" -> below(1)
        [] part.op = "zip" -> LET a == below(1) b == below(2) of(s, i) == IF i \in DOMAIN s THEN <<s[i]>> ELSE <<>> IN
             Once(Concat([i \in 1..(Len(a) + Len(b)) |-> of(a, i) \o of(b, i)]))
Reverse(s) == [i \in DOMAIN s |-> s[Len(s) + 1 - i]]

---------------------------------------------------------------------------
(* pages has the query that the caller is reading, and the keys that it has been given *)
Keys(items) == [i \in DOMAIN items |-> items[i].key]
None == [shape |-> "none"]
allVars == <<calls, graph, seen, changes, pages>>
MCInit == Init /\ graph = FirstGraph /\ seen = [t \in Things |-> {FirstGraph[t]}] /\ changes = 0 /\ pages = None

BeginPage == \E c \in Callers :
  /\ \/ /\ pages = None
        /\ \E shape \in Shapes, size \in Sizes, forward \in BOOLEAN :
             /\ forward \/ shape \in CanBeBackward
             /\ pages' = [shape |-> shape, size |-> IF IsPaged(shape) THEN size ELSE 1, forward |-> forward, keys |-> <<>>, after |-> <<>>, isEnded |-> FALSE]
     \/ pages # None /\ ~pages.isEnded /\ pages.keys # <<>> /\ pages' = pages
  /\ Begin(c, QueryOf(pages'.shape), pages'.size, pages'.after, pages'.forward, 2, 1, TRUE, FALSE)
  /\ seen' = [t \in Things |-> {graph[t]}] /\ UNCHANGED <<graph, changes>>
Answers == \E c \in Callers : calls[c].at = "asking" /\ \E ask \in AsksOf(calls[c]) : Answer(c, ask[2], AnswerTo(ask[2])) /\ UNCHANGED <<graph, seen, changes, pages>>
Returns == \E c \in Callers :
  /\ Return(c) /\ UNCHANGED <<graph, seen, changes>>
  /\ LET found == calls[c].found IN
     pages' = [pages EXCEPT !.keys = @ \o Keys(found), !.isEnded = ~calls[c].isMore, !.after = IF found = <<>> THEN @ ELSE found[Len(found)].cur]
(* An edge is there only if its nodes were, as they can be removed first *)
Change ==
  /\ changes < MaxChanges /\ changes' = changes + 1
  /\ \E t \in Things : \E val \in (IF t < 4 THEN 0..2 ELSE 0..1) \ {graph[t]} :
       /\ graph' = [graph EXCEPT ![t] = val] /\ seen' = [seen EXCEPT ![t] = @ \cup {val}]
  /\ UNCHANGED <<calls, pages>>
MCNext == BeginPage \/ Answers \/ Returns \/ Change
MCSpec == MCInit /\ [][MCNext]_allVars /\ WF_allVars(Answers) /\ WF_allVars(Returns)

IsFound(c) == calls[c].at = "found"
IsOfNodes(shape) == shape \notin {"edges", "byEnds", "first"}
(* Each was there while the query was read, and once in a page *)
ItemsWereThere == \A c \in Callers : IsFound(c) => \A i \in DOMAIN calls[c].found : LET item == calls[c].found[i] IN item.val # Nothing /\ item.val \in seen[item.key]
NodesAreGivenOnce == \A c \in Callers : IsFound(c) /\ IsOfNodes(pages.shape) => \A i, j \in DOMAIN calls[c].found : i # j => calls[c].found[i].key # calls[c].found[j].key
(* If nothing changes then the pages have what they should. There is another page only if there is something for it, but   *)
(* a node of several edges could have been on a page before.                                                              *)
PagesAreRight == \A c \in Callers : IsFound(c) /\ changes = 0 =>
  LET call == calls[c]
      all == All(call.q, 1)
      expected == IF pages.forward THEN all ELSE Reverse(all)
      keys == IF IsOfNodes(pages.shape) THEN Once(pages.keys \o Keys(call.found)) ELSE pages.keys \o Keys(call.found)
  IN  /\ keys = SubSeq(expected, 1, Len(keys)) /\ Len(keys) <= Len(expected)
      /\ call.isMore => Len(call.found) = call.size /\ (pages.shape \notin {"ends", "zip"} => Len(keys) < Len(expected))
      /\ ~call.isMore => Len(keys) = Len(expected)
FailuresAreRight == \A c \in Callers : calls[c].at = "failed" /\ changes = 0 => pages.shape = "single" /\ Len(All(calls[c].q, 1)) > 1
CallsEnd == \A c \in Callers : (calls[c].at # "idle") ~> (calls[c].at = "idle")
=============================================================================
