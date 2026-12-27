// Proves that ids and predicates read back as they were written, and that asking for the
// predicates with some prefix finds the right ones, in the order that DynamoDB sorts them.
//
// A predicate is some parts with # between them. Only the value of a property may contain
// a #. This is a model of HasType, HasProp, HasInEdge, HasInEdgeProp and the others in
// GraphlessDB.Domain, and of GlobalId; GraphValuesTests compares them.
include "TextDecision.dfy"

module KeyText {
  import opened TextDecision

  function Join(parts: seq<string>): string
    requires |parts| > 0
  {
    if |parts| == 1 then parts[0] else parts[0] + "#" + Join(parts[1..])
  }

  function Split(s: string): (parts: seq<string>)
    ensures |parts| > 0
  {
    if |s| == 0 then [""]
    else if s[0] == '#' then [""] + Split(s[1..])
    else var rest := Split(s[1..]); [[s[0]] + rest[0]] + rest[1..]
  }

  predicate IsPlain(s: string) { '#' !in s }

  lemma SplitPlain(s: string)
    requires IsPlain(s)
    ensures Split(s) == [s]
  {
    if |s| > 0 { SplitPlain(s[1..]); assert s == [s[0]] + s[1..]; }
  }

  lemma SplitAppend(a: string, b: string)
    ensures Split(a + "#" + b) == Split(a) + Split(b)
  {
    if |a| == 0 {
      assert a + "#" + b == "#" + b;
      assert ("#" + b)[1..] == b;
    } else {
      assert (a + "#" + b)[1..] == a[1..] + "#" + b;
      SplitAppend(a[1..], b);
    }
  }

  lemma SplitJoin(parts: seq<string>)
    requires |parts| > 0 && forall p <- parts :: IsPlain(p)
    ensures Split(Join(parts)) == parts
  {
    SplitPlain(parts[0]);
    if |parts| > 1 {
      SplitJoin(parts[1..]);
      SplitAppend(parts[0], Join(parts[1..]));
    } else { assert parts == [parts[0]]; }
  }

  lemma JoinSplit(s: string)
    ensures Join(Split(s)) == s
  {
    if |s| > 0 {
      JoinSplit(s[1..]);
      var rest := Split(s[1..]);
      if s[0] == '#' {
        assert Split(s)[1..] == rest;
        assert s == "" + "#" + s[1..];
      } else {
        assert Split(s)[1..] == rest[1..];
        assert s == [s[0]] + s[1..];
      }
    }
  }

  lemma JoinAppend(a: seq<string>, b: seq<string>)
    requires |a| > 0 && |b| > 0
    ensures Join(a + b) == Join(a) + "#" + Join(b)
  {
    if |a| == 1 { assert (a + b)[1..] == b; }
    else {
      assert (a + b)[1..] == a[1..] + b;
      JoinAppend(a[1..], b);
    }
  }

  // --- Predicates ---

  // before: the graph, the kind of predicate, types and names, up to the value if there is one
  // value:  only for a property
  // after:  ids
  datatype Predicate = Predicate(before: seq<string>, value: seq<string>, after: seq<string>)

  predicate IsValid(p: Predicate) {
    && |p.before| > 0 && |p.after| > 0 && |p.value| <= 1
    && (forall s <- p.before :: IsPlain(s)) && (forall s <- p.after :: IsPlain(s))
  }

  function Write(p: Predicate): string requires IsValid(p) { Join(p.before + p.value + p.after) }

  // Each kind has its own number of parts. What is between is the value.
  function Parse(text: string, before: nat, hasValue: bool, after: nat): Predicate
    requires before > 0 && after > 0
    requires |Split(text)| >= before + after + if hasValue then 1 else 0
  {
    var parts := Split(text);
    Predicate(parts[..before], if hasValue then [Join(parts[before..|parts| - after])] else [], parts[|parts| - after..])
  }

  lemma ReadsBack(p: Predicate)
    requires IsValid(p)
    ensures |Split(Write(p))| >= |p.before| + |p.value| + |p.after|
    ensures Parse(Write(p), |p.before|, |p.value| == 1, |p.after|) == p
  {
    SplitJoin(p.before);
    SplitJoin(p.after);
    if |p.value| == 0 {
      assert p.before + p.value + p.after == p.before + p.after;
      SplitJoin(p.before + p.after);
    } else {
      var v := p.value[0];
      JoinAppend(p.before + p.value, p.after);
      JoinAppend(p.before, p.value);
      SplitAppend(Join(p.before + p.value), Join(p.after));
      SplitAppend(Join(p.before), v);
      JoinSplit(v);
      var parts := Split(Write(p));
      assert parts == p.before + Split(v) + p.after;
      assert parts[|p.before|..|parts| - |p.after|] == Split(v);
      assert parts[|parts| - |p.after|..] == p.after;
      assert p.value == [v];
    }
  }

  // Two rows of a node are the same only if they are for the same thing
  lemma DifferentPredicatesHaveDifferentText(p: Predicate, q: Predicate)
    requires IsValid(p) && IsValid(q) && |p.before| == |q.before| && |p.value| == |q.value| && |p.after| == |q.after|
    requires Write(p) == Write(q)
    ensures p == q
  {
    ReadsBack(p); ReadsBack(q);
  }

  predicate StartsWith(s: string, prefix: string) { |prefix| <= |s| && s[..|prefix|] == prefix }

  // Looking for some parts, with a # after them, finds only predicates that start with
  // those parts. So a graph called app does not find those of app2.
  lemma PrefixFindsWholeParts(p: Predicate, parts: seq<string>)
    requires IsValid(p) && 0 < |parts| <= |p.before| && forall s <- parts :: IsPlain(s)
    ensures StartsWith(Write(p), Join(parts) + "#") <==> parts == p.before[..|parts|]
  {
    var all := p.before + p.value + p.after;
    var n := |parts|;
    if parts == p.before[..n] {
      assert all == parts + all[n..];
      JoinAppend(parts, all[n..]);
      assert Join(all) == Join(parts) + "#" + Join(all[n..]);
    }
    if StartsWith(Write(p), Join(parts) + "#") {
      var rest := Write(p)[|Join(parts)| + 1..];
      assert Write(p) == Join(parts) + "#" + rest;
      SplitAppend(Join(parts), rest);
      SplitJoin(parts);
      assert Split(Write(p))[..n] == parts;
      assert Split(Write(p))[..n] == p.before[..n] by { ReadsBack(p); assert Split(Write(p))[..|p.before|] == p.before; }
    }
  }

  // Clearing a graph used to look for its name without the #
  lemma NameAloneFindsOtherGraphs()
    ensures StartsWith("app2#type#User#1", "app") && !StartsWith("app2#type#User#1", "app" + "#")
  {
    assert "app2#type#User#1"[..4][3] == '2' && ("app" + "#")[3] == '#';
  }

  // An id is read by splitting at the first #, as a type's name cannot contain one
  function FirstHash(s: string): nat ensures FirstHash(s) <= |s| {
    if |s| == 0 || s[0] == '#' then 0 else 1 + FirstHash(s[1..])
  }

  lemma IdReadsBack(kind: string, id: string)
    requires IsPlain(kind)
    ensures
      var text := kind + "#" + id;
      var at := FirstHash(text);
      at < |text| && text[..at] == kind && text[at + 1..] == id
  {
    if |kind| > 0 {
      var text := kind + "#" + id;
      assert text[1..] == kind[1..] + "#" + id;
      IdReadsBack(kind[1..], id);
      assert kind == [kind[0]] + kind[1..];
      assert text[..FirstHash(text)] == [text[0]] + text[1..][..FirstHash(text[1..])];
    }
  }

  // --- Order ---

  // The order of characters, which is that of the bytes in UTF-8, as DynamoDB uses
  predicate Less(a: string, b: string) {
    |b| > 0 && (|a| == 0 || a[0] < b[0] || (a[0] == b[0] && Less(a[1..], b[1..])))
  }

  // The strings with a prefix are together, so what is outside is before or after them all
  lemma PrefixIsARange(prefix: string, s: string, other: string)
    requires StartsWith(s, prefix) && !StartsWith(other, prefix)
    ensures Less(other, prefix) ==> Less(other, s)
    ensures !Less(other, prefix) ==> Less(s, other)
  {
    if |prefix| > 0 {
      if |other| > 0 && other[0] == prefix[0] {
        assert StartsWith(s[1..], prefix[1..]);
        assert !StartsWith(other[1..], prefix[1..]) by {
          if StartsWith(other[1..], prefix[1..]) { assert other == [other[0]] + other[1..]; assert prefix == [prefix[0]] + prefix[1..]; }
        }
        PrefixIsARange(prefix[1..], s[1..], other[1..]);
      }
    }
  }

  // --- The same order, for .NET strings ---

  // .NET strings are UTF-16, in which a character from U+10000 has two units. Those units
  // are less than U+E000, so comparing units puts such characters in the wrong place.
  function Units(c: int): seq<Unit>
    requires 0 <= c < 0xD800 || 0xE000 <= c < 0x110000
  {
    if c < 0x10000 then [c as Unit] else [(0xD800 + (c - 0x10000) / 0x400) as Unit, (0xDC00 + (c - 0x10000) % 0x400) as Unit]
  }

  lemma RankIsInOrder(c: int, d: int)
    requires (0 <= c < 0xD800 || 0xE000 <= c < 0x110000) && (0 <= d < 0xD800 || 0xE000 <= d < 0x110000) && c < d
    ensures
      var a, b := Units(c), Units(d);
      Rank(a[0]) < Rank(b[0]) || (a[0] == b[0] && |a| == |b| == 2 && Rank(a[1]) < Rank(b[1]))
  {}

  lemma UnitsAloneAreNotInOrder()
    ensures Units(0xFF01)[0] > Units(0x1F600)[0]
  {}

  // The first different character decides, or else the shorter text is first
  predicate LessText(a: seq<int>, b: seq<int>) {
    |b| > 0 && (|a| == 0 || a[0] < b[0] || (a[0] == b[0] && LessText(a[1..], b[1..])))
  }

  predicate IsCharacter(c: int) { 0 <= c < 0xD800 || 0xE000 <= c < 0x110000 }

  function AllUnits(text: seq<int>): seq<Unit>
    requires forall c <- text :: IsCharacter(c)
  {
    if |text| == 0 then [] else assert IsCharacter(text[0]) by { assert text[0] in text; } Units(text[0]) + AllUnits(text[1..])
  }

  function Same(a: seq<Unit>, b: seq<Unit>): (n: nat)
    ensures n <= |a| && n <= |b| && a[..n] == b[..n] && (n < |a| && n < |b| ==> a[n] != b[n])
  {
    if |a| == 0 || |b| == 0 || a[0] != b[0] then 0 else 1 + Same(a[1..], b[1..])
  }

  function Compare(a: seq<Unit>, b: seq<Unit>): Small
    requires |a| < 0x4000_0000 && |b| < 0x4000_0000
  {
    var n := Same(a, b);
    CompareText(|a| as Small, |b| as Small, n as Small, if n < |a| then a[n] else 0, if n < |b| then b[n] else 0)
  }

  lemma SameAfter(p: seq<Unit>, a: seq<Unit>, b: seq<Unit>)
    ensures Same(p + a, p + b) == |p| + Same(a, b)
  {
    if |p| == 0 { assert p + a == a && p + b == b; }
    else {
      assert (p + a)[1..] == p[1..] + a && (p + b)[1..] == p[1..] + b;
      SameAfter(p[1..], a, b);
    }
  }

  // What both texts start with does not change their order
  lemma CompareAfter(p: seq<Unit>, a: seq<Unit>, b: seq<Unit>)
    requires |p + a| < 0x4000_0000 && |p + b| < 0x4000_0000
    ensures Compare(p + a, p + b) == 0 <==> Compare(a, b) == 0
    ensures Compare(p + a, p + b) < 0 <==> Compare(a, b) < 0
  {
    SameAfter(p, a, b);
  }

  // The first unit decides if it differs
  lemma FirstUnitDecides(a: seq<Unit>, b: seq<Unit>)
    requires 0 < |a| < 0x4000_0000 && 0 < |b| < 0x4000_0000 && a[0] != b[0]
    ensures Compare(a, b) != 0
    ensures Compare(a, b) < 0 <==> Rank(a[0]) < Rank(b[0])
  {
    assert Same(a, b) == 0;
  }

  // The first character decides if it differs
  lemma FirstCharacterDecides(c: int, d: int, s: seq<Unit>, t: seq<Unit>)
    requires IsCharacter(c) && IsCharacter(d) && c < d
    requires |Units(c) + s| < 0x4000_0000 && |Units(d) + t| < 0x4000_0000
    ensures Compare(Units(c) + s, Units(d) + t) < 0
    ensures Compare(Units(d) + t, Units(c) + s) > 0
  {
    var x, y := Units(c), Units(d);
    RankIsInOrder(c, d);
    if x[0] == y[0] {
      var p, v, w := [x[0]], [x[1]] + s, [y[1]] + t;
      assert x + s == p + v && y + t == p + w;
      CompareAfter(p, v, w);
      CompareAfter(p, w, v);
      FirstUnitDecides(v, w);
      FirstUnitDecides(w, v);
    } else {
      FirstUnitDecides(x + s, y + t);
      FirstUnitDecides(y + t, x + s);
    }
  }

  // What ships puts whole texts in the order of their characters
  lemma CompareIsInOrder(a: seq<int>, b: seq<int>)
    requires (forall c <- a :: IsCharacter(c)) && (forall c <- b :: IsCharacter(c))
    requires |AllUnits(a)| < 0x4000_0000 && |AllUnits(b)| < 0x4000_0000
    ensures LessText(a, b) <==> Compare(AllUnits(a), AllUnits(b)) < 0
    ensures a == b <==> Compare(AllUnits(a), AllUnits(b)) == 0
  {
    if |a| > 0 && |b| > 0 {
      assert a[0] in a && b[0] in b;
      var s, t := AllUnits(a[1..]), AllUnits(b[1..]);
      if a[0] == b[0] {
        CompareAfter(Units(a[0]), s, t);
        CompareIsInOrder(a[1..], b[1..]);
        assert a == [a[0]] + a[1..] && b == [b[0]] + b[1..];
      } else if a[0] < b[0] {
        FirstCharacterDecides(a[0], b[0], s, t);
      } else {
        FirstCharacterDecides(b[0], a[0], t, s);
      }
    }
  }

  // Cutting gives a part that is no longer than asked, and never keeps the first half of a character
  lemma CutKeepsCharacters(text: seq<Unit>, limit: Small)
    requires 0 < limit && |text| < 0x4000_0000
    ensures
      var splits := limit as int <= |text| && 0xD800 <= text[limit as int - 1] < 0xDC00;
      var n := CutAt(|text| as Small, limit, splits);
      && 0 <= n <= limit && n as int <= |text| && (n as int < |text| ==> n as int >= limit as int - 1)
      && (n as int < |text| && n == limit ==> !(0xD800 <= text[n as int - 1] < 0xDC00))
  {}

  // --- Keys ---

  // Keys with three parts, given the order of each part as a number
  function CompareKeys(a: (int, int, int), b: (int, int, int)): Small {
    CompareInTurn(Sign(a.0 - b.0), Sign(a.1 - b.1), Sign(a.2 - b.2))
  }

  function Sign(x: int): Small { if x < 0 then -1 else if x > 0 then 1 else 0 }

  // An order, in which only equal keys are equal
  lemma KeysAreInOrder(a: (int, int, int), b: (int, int, int), c: (int, int, int))
    ensures CompareKeys(a, b) == 0 <==> a == b
    ensures CompareKeys(a, b) == -CompareKeys(b, a)
    ensures CompareKeys(a, b) < 0 && CompareKeys(b, c) < 0 ==> CompareKeys(a, c) < 0
  {}

  lemma WrittenPredicatesHaveTheirParts(p: Predicate)
    requires IsValid(p) && |p.before| + |p.after| < 100 && |Split(Write(p))| < 0x4000_0000
    ensures HasParts(|Split(Write(p))| as Small, (|p.before| + |p.after|) as Small, |p.value| == 1)
  {
    ReadsBack(p);
    if |p.value| == 0 {
      assert p.before + p.value + p.after == p.before + p.after;
      SplitJoin(p.before + p.after);
    }
  }
}
