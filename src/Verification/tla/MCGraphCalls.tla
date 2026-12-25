---------------------------- MODULE MCGraphCalls ----------------------------
(* What there is to check of GraphCalls.tla with a few rows. For puts, there are two nodes with an edge between them, of  *)
(* which other calls change the node's and the edge's properties, and remove and add them. For queries, there are two     *)
(* nodes, whose rows for a property are read while they change.                                                           *)
EXTENDS GraphCalls
CONSTANT Scenario

---------------------------------------------------------------------------
(* Puts. Node 1 has a property, whose value is 1 or 2, and node 2 has none. The edge is from node 1 to node 2, and its    *)
(* property is 21 or 22. Node 1 has another edge of that type, with the property row 7 before those of the edge.         *)
RowsOfAll == [x \in {1, 2, 3, 21, 22} |-> CASE x = 1 -> {3} [] x = 2 -> {4} [] x = 3 -> {} [] x = 21 -> {8, 10} [] x = 22 -> {9, 11}]
Plain == <<99, -1, -1>>
Rows(content) == {<<k, Plain>> : k \in RowsOfAll[content]}
FirstTable == [k \in 1..11 |-> CASE k = 1 -> <<1, 0, 0>> [] k = 2 -> <<3, 0, 0>> [] k = 3 \/ k = 7 -> Plain [] OTHER -> None]

(* A caller has read the node, so its content is of a version that was there *)
NodePart(key, op, touch, checked, unprotected, content) ==
  [type |-> "node", key |-> key, op |-> op, node |-> table[key][2] + (IF op = "none" THEN 0 ELSE 1), edges |-> table[key][3], touch |-> touch,
   checked |-> checked, unprotected |-> unprotected, content |-> content, sides |-> IF key = 1 THEN <<{5}, {}>> ELSE <<{}, {6}>>,
   own |-> IF touch = "none" THEN {} ELSE IF key = 1 THEN {5} ELSE {6}, props |-> IF key = 1 THEN {3, 4} ELSE {},
   want |-> IF op = "delete" THEN {} ELSE Rows(content), extra |-> {}]
EdgePart(op, content) ==
  [type |-> "edge", keys |-> <<5, 6>>, op |-> op, content |-> content, sides |-> <<{7, 8, 9}, {10, 11}>>,
   pairs |-> {<<8, 10>>, <<10, 8>>, <<9, 11>>, <<11, 9>>}, want |-> IF op = "delete" THEN {} ELSE Rows(content), extra |-> {}]

BeginAPut(c) ==
  \/ table[1] # None /\ \E content \in {1, 2} : BeginPut(c, <<NodePart(1, "update", "none", FALSE, FALSE, content)>>)
  \/ table[1] # None /\ BeginPut(c, <<NodePart(1, "delete", "none", FALSE, FALSE, table[1][1])>>)
  \/ table[1] # None /\ BeginPut(c, <<NodePart(1, "delete", "removes", FALSE, FALSE, table[1][1]), NodePart(2, "none", "removes", FALSE, TRUE, 3), EdgePart("delete", 21)>>)
  \/ \E op \in {"create", "update", "delete"}, content \in {21, 22}, checked \in BOOLEAN :
       /\ op = "delete" => content = 21
       /\ checked => table[1] # None
       /\ LET touch == IF op = "delete" THEN "removes" ELSE "adds" IN
          BeginPut(c, <<IF checked THEN NodePart(1, "none", touch, TRUE, FALSE, 1) ELSE NodePart(1, "none", touch, FALSE, TRUE, 1),
                        NodePart(2, "none", touch, FALSE, TRUE, 3), EdgePart(op, content)>>)

(* Stores answer a query that does not lag in one way *)
RECURSIVE InOrder(_, _)
InOrder(ks, forward) ==
  IF ks = {} THEN <<>>
  ELSE LET k == CHOOSE k \in ks : \A l \in ks : IF forward THEN k <= l ELSE k >= l IN <<k>> \o InOrder(ks \ {k}, forward)
Exactly(wanted, after, limit, forward, t) ==
  LET there == InOrder({k \in wanted : t[k] # None /\ (after = 0 \/ Before(forward, after, k))}, forward) IN
  [items |-> [i \in 1..Smaller(Len(there), limit) |-> <<there[i], t[there[i]]>>], more |-> Len(there) > limit]

Stamps(c) == [i \in DOMAIN calls[c].parts |-> <<10 * begun + c, 0>>]
ContinuePut(c) ==
  \/ \E i \in 1..3 :
       \/ ReadVersion(c, i) \/ ReadStamps(c, i) \/ ReadRest(c, i)
       \/ /\ IsAt(c, i, "nodes", "rows")
          /\ LET a == Exactly(Part(c, i).props, State(c, i).after[1], Most, TRUE, table) IN ReadRows(c, i, a.items, a.more)
       \/ \E d \in 1..2 :
            \/ /\ IsAt(c, i, "nodes", "sides")
               /\ LET a == Exactly(Part(c, i).sides[d], State(c, i).after[d], EdgesAsked(Part(c, i)), TRUE, table) IN ReadEdges(c, i, d, a.items, a.more)
            \/ /\ IsAt(c, i, "edges", "rows")
               /\ LET a == Exactly(Part(c, i).sides[d], State(c, i).after[d], Most, TRUE, table) IN ReadSide(c, i, d, a.items, a.more)
  \/ Commit(c, Stamps(c))

RowsThere(ks) == {k \in ks : table[k] # None}
ContentRows(key) == IF table[key] = None THEN {} ELSE RowsOf[table[key][1]]
NodeRowsMatch == Scenario = "Puts" => RowsThere({3, 4}) = ContentRows(1)
EdgeRowsMatch == Scenario = "Puts" => /\ table[5] = table[6]
                                      /\ RowsThere({8, 9, 10, 11}) = ContentRows(5)
EdgesHaveNodes == Scenario = "Puts" /\ table[5] # None => table[1] # None /\ table[2] # None

---------------------------------------------------------------------------
(* Queries. The rows of nodes 1 and 2 are 11 and 12, in the index by type. Those for their property, which is 1 or 2, are *)
(* 21 and 22 if it is 1, and 23 and 24 if it is 2. An earlier version of the library wrote row 24, which is not what it   *)
(* would be now.                                                                                                          *)
QueryRowsOf == [x \in {1, 2, 3, 4} |-> CASE x = 1 -> {21} [] x = 2 -> {23} [] x = 3 -> {22} [] x = 4 -> {25}]
Written(content) == IF content = 4 THEN {24} ELSE RowsOf[content]
QueryKeys == {11, 12, 21, 22, 23, 24}
QueryOwner == [k \in QueryKeys |-> IF k \in {11, 21, 23} THEN 11 ELSE 12]
QueryRank == [k \in QueryKeys |-> k]
PutRank == [k \in 1..11 |-> k]
PutOwner == [k \in 1..11 |-> IF k \in {2, 6, 10, 11} THEN 2 ELSE 1]
ContentsOf(owner) == IF owner = 11 THEN {1, 2} ELSE {3, 4}
SecondTable == [k \in QueryKeys |-> CASE k = 11 -> <<1, 0, 0>> [] k = 21 -> Plain [] OTHER -> None]

(* All rows of a node change at once, which the index can have some of before others *)
ChangeNode(owner, content) ==
  /\ calls[0].at = "idle" /\ begun < MaxCalls /\ begun' = begun + 1
  /\ content # table[owner][1]
  /\ LET row == IF content = 0 THEN None ELSE <<content, begun', 0>>
         new == [k \in Keys |-> IF k = owner THEN row
                                ELSE IF Owner[k] # owner THEN table[k]
                                ELSE IF content # 0 /\ k \in Written(content) THEN Plain ELSE None]
     IN SetTable(new) /\ SetCall(0, Idle, new)

Query(wanted, low, fits) == [wanted |-> wanted, starts |-> IF fits # {} THEN {21, 22} ELSE {21, 22, 23, 24}, low |-> low, filtered |-> fits # {}, fits |-> fits]
BeginAQuery(c) ==
  \E consistent, forward \in BOOLEAN, limit \in 1..2 :
    \/ BeginPage(c, IF consistent THEN "type" ELSE "copies", <<<<Query({11}, 10, {}), Query({12}, 10, {})>>>>, 0, forward, limit, consistent)
    \/ \E cursor \in {0, 22} : BeginPage(c, "value", <<<<Query({21, 23}, 20, {}), Query({22, 24}, 20, {})>>>>, cursor, forward, limit, consistent)
    \/ BeginPage(c, "value", <<<<Query({21}, 20, {99}), Query({22}, 20, {99})>>>>, 0, forward, limit, consistent)
    \/ consistent /\ forward /\ limit = 1 /\ BeginClear(c, <<{11, 21, 23}, {12, 22, 24}>>)
    \/ forward /\ limit = 1 /\ \E must \in BOOLEAN : BeginGet(c, <<12, 11>>, must, consistent)

Values == UNION {ever[k] : k \in Keys}
LaggingTables(ks) == {[k \in Keys |-> IF k \in ks THEN f[k] ELSE table[k]] : f \in {f \in [ks -> Values] : \A k \in ks : f[k] \in ever[k]}}
ContinueQuery(c) ==
  \/ /\ calls[c].at = "paging"
     /\ \E g \in DOMAIN calls[c].groups : \E i \in DOMAIN calls[c].groups[g] :
          LET q == calls[c].groups[g][i] IN
          /\ calls[c].state[g][i].at = "ask"
          /\ \E t \in LaggingTables(q.wanted) :
               LET a == Exactly(q.wanted, calls[c].state[g][i].after, calls[c].limit, calls[c].forward, t) IN ReadPage(c, g, i, a.items, a.more)
  \/ calls[c].at = "owners" /\ \E t \in LaggingTables(IF calls[c].consistent THEN {} ELSE {11, 12}) : ReadOwners(c, t)
  \/ calls[c].at = "getting" /\ \E t \in LaggingTables(IF calls[c].consistent THEN {} ELSE {11, 12}) : Get(c, t)
  \/ ReadAgain(c) \/ ReadStored(c) \/ ReadLast(c)
  \/ /\ calls[c].at = "clearing"
     /\ \E p \in DOMAIN calls[c].partitions :
          \/ calls[c].state[p].at = "ask" /\ LET a == Exactly(calls[c].partitions[p], 0, Most, TRUE, table) IN ReadToClear(c, p, a.items, a.more)
          \/ RemoveFound(c, p)

---------------------------------------------------------------------------
Returned(call) == Result(call)

(* Each node was there during the call, or before it if the call may lag, and only once. For a row of a property, it had  *)
(* that value.                                                                                                            *)
NodesAreRight == \A c \in Callers : Is(c, "found", "page") => LET call == calls[c] IN
  /\ \A i \in DOMAIN Returned(call) :
       LET e == Returned(call)[i] IN
       /\ e[2] \in (IF call.consistent THEN call.seen ELSE ever)[Owner[e[1]]]
       /\ call.mode = "value" => e[1] \in Written(e[2][1])
  /\ call.consistent \/ call.mode = "value" => \A i, j \in DOMAIN Returned(call) : i # j => Owner[Returned(call)[i][1]] # Owner[Returned(call)[j][1]]
(* If nothing has changed since the graph was as it is, the page has all that it should up to its last row *)
NothingIsMissed == \A c \in Callers : Is(c, "found", "page") => LET call == calls[c] IN
  (\A k \in Keys : ever[k] = {table[k]}) =>
    \A g \in DOMAIN call.groups : \A q \in ToSet(call.groups[g]) : \A k \in q.wanted :
      \/ table[k] = None \/ \E i \in DOMAIN Returned(call) : Returned(call)[i][1] = k
      \/ call.cursor # 0 /\ ~Before(call.forward, call.cursor, Rank[k])
      \/ call.page.more /\ Len(call.page.rows) = call.limit /\ Before(call.forward, Rank[call.page.rows[call.limit][1]], Rank[k])
(* Each row was not there at some time while the graph was being cleared *)
ClearedAll == \A c \in Callers : Is(c, "cleared", "clear") => \A k \in Keys : None \in calls[c].seen[k]

---------------------------------------------------------------------------
Init ==
  /\ table = IF Scenario = "Puts" THEN FirstTable ELSE SecondTable
  /\ ever = [k \in Keys |-> {table[k]}] /\ calls = [c \in Callers |-> Idle] /\ begun = 0
Continue(c) == IF Scenario = "Puts" THEN ContinuePut(c) ELSE ContinueQuery(c)
Next ==
  \/ \E c \in Callers \ {0} : (IF Scenario = "Puts" THEN BeginAPut(c) ELSE BeginAQuery(c)) \/ Continue(c) \/ Return(c)
  \/ Scenario = "Queries" /\ \E owner \in {11, 12} : \E content \in {0} \cup ContentsOf(owner) : ChangeNode(owner, content)
Spec == Init /\ [][Next]_vars /\ \A c \in Callers \ {0} : WF_vars(Continue(c)) /\ WF_vars(Return(c))
CallsEnd == \A c \in Callers : (calls[c].at # "idle") ~> (calls[c].at = "idle")
=============================================================================
