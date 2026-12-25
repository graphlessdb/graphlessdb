// Proves that numbers sort in order when stored as text. DynamoDB sorts a property's
// values as text, so SortableNumber writes each number as
//
//   a sign:     1 if negative, 2 for zero, 3 if positive
//   its size:   one character, which is higher for a higher power of ten
//   its digits: as they are normally written if positive, or else with each character
//               replaced so that they sort in the opposite order
//
// The predicate has a # after the value. The digits of a negative fraction now end in ~,
// because -1.5 is less than -1 but "1.5" starts with "1".
//
// This is a model of SortableNumber in GraphlessDB.Domain. Bug82NumbersSortInOrder and
// RandomNumbersSortInOrder compare the C# with it.
include "TextDecision.dfy"

module Numbers {
  import opened TextDecision

  type Digit = d: int | 0 <= d <= 9

  // Digits after a point, or with one after the first p of them: d0.d1d2... times a power
  // of ten, which is what comes from the size
  type Digits = seq<Digit>

  // A number that is not zero
  datatype Number = Number(negative: bool, exponent: int, digits: Digits)

  predicate IsValid(n: Number) { |n.digits| > 0 && n.digits[0] != 0 }

  // --- What the numbers are ---

  function Power(n: nat): nat { if n == 0 then 1 else 10 * Power(n - 1) }

  // The digits as a whole number, as though there were n of them
  function Whole(d: Digits, n: nat): nat {
    if n == 0 then 0 else (if |d| == 0 then 0 else d[0] * Power(n - 1)) + Whole(if |d| == 0 then [] else d[1..], n - 1)
  }

  lemma WholeIsLess(d: Digits, n: nat)
    ensures Whole(d, n) < Power(n)
  {
    if n > 0 {
      WholeIsLess(if |d| == 0 then [] else d[1..], n - 1);
      if |d| > 0 { assert d[0] * Power(n - 1) <= 9 * Power(n - 1) by { Multiply(d[0], 9, Power(n - 1)); } }
    }
  }

  lemma Multiply(a: nat, b: nat, c: nat)
    requires a <= b
    ensures a * c <= b * c
  {}

  // 10^exponent * d0.d1d2..., scaled to be a whole number: low and places are large enough
  function Scaled(n: Number, low: int, places: nat): int
    requires low <= n.exponent
  {
    var size := Whole(n.digits, places) * Power(n.exponent - low);
    if n.negative then -size else size
  }

  ghost predicate IsLess(a: Number, b: Number, low: int, places: nat)
    requires low <= a.exponent && low <= b.exponent
  {
    Scaled(a, low, places) < Scaled(b, low, places)
  }

  // --- The text ---

  const Hash := 35
  const Point := 46
  const Tilde := 126

  function Text(d: Digits): seq<int> { seq(|d|, i requires 0 <= i < |d| => Code(d[i])) }

  function Code(d: Digit): int { 48 + d }

  // With a point after the first p. Before the first digit there may be 0. and more zeros,
  // which are the same for every number of the same size, so are left out here.
  function Layout(d: Digits, p: nat): seq<int> {
    if p == 0 || |d| == 0 then Text(d)
    else [Code(d[0])] + if p == 1 then (if |d| == 1 then [] else [Point] + Text(d[1..])) else Layout(d[1..], p - 1)
  }

  function Invert(s: seq<int>): seq<int> { seq(|s|, i requires 0 <= i < |s| => 106 - s[i]) }

  // places(e) is where the point goes, which depends only on the size
  function Encode(n: Number, places: int -> nat): seq<int> {
    var text := Layout(n.digits, places(n.exponent));
    if n.negative then [49, SizeOf(true, n.exponent)] + Invert(text) + [Tilde, Hash]
    else [51, SizeOf(false, n.exponent)] + text + [Hash]
  }

  predicate Before(a: seq<int>, b: seq<int>) {
    |b| > 0 && (|a| == 0 || a[0] < b[0] || (a[0] == b[0] && Before(a[1..], b[1..])))
  }

  // --- The proof ---

  // The same digits, with zeros after them
  predicate IsZero(d: Digits) { forall i | 0 <= i < |d| :: d[i] == 0 }

  predicate Smaller(a: Digits, b: Digits) {
    if |b| == 0 then false
    else if |a| == 0 then !IsZero(b)
    else a[0] < b[0] || (a[0] == b[0] && Smaller(a[1..], b[1..]))
  }

  lemma ZeroIsZero(d: Digits, n: nat)
    requires IsZero(d)
    ensures Whole(d, n) == 0
  {
    if n > 0 && |d| > 0 { ZeroIsZero(d[1..], n - 1); }
    else if n > 0 { ZeroIsZero([], n - 1); }
  }

  lemma SmallerIfWholeIs(a: Digits, b: Digits, n: nat)
    requires |a| <= n && |b| <= n && Whole(a, n) < Whole(b, n)
    ensures Smaller(a, b)
  {
    if |b| == 0 { ZeroIsZero(b, n); }
    else if |a| == 0 { if IsZero(b) { ZeroIsZero(b, n); } }
    else {
      hide Power();
      var p, ra, rb := Power(n - 1), Whole(a[1..], n - 1), Whole(b[1..], n - 1);
      var x: nat, y: nat := a[0], b[0];
      assert Whole(a, n) == x * p + ra && Whole(b, n) == y * p + rb;
      WholeIsLess(b[1..], n - 1);
      if x == y { SmallerIfWholeIs(a[1..], b[1..], n - 1); }
      else if x > y {
        Multiply(y + 1, x, p);
        assert (y + 1) * p == y * p + p;
        assert false;
      }
    }
  }

  // The # is lower than the characters in the text, and the ~ is higher
  lemma TextIsInOrder(a: Digits, b: Digits)
    requires Smaller(a, b)
    ensures Before(Text(a) + [Hash], Text(b) + [Hash])
    ensures Before(Invert(Text(b)) + [Tilde, Hash], Invert(Text(a)) + [Tilde, Hash])
  {
    TextStarts(b);
    if |a| > 0 {
      TextStarts(a);
      if a[0] == b[0] { TextIsInOrder(a[1..], b[1..]); }
    }
  }

  lemma TextStarts(d: Digits)
    requires |d| > 0
    ensures
      && (Text(d) + [Hash])[0] == Code(d[0]) && (Text(d) + [Hash])[1..] == Text(d[1..]) + [Hash]
      && (Invert(Text(d)) + [Tilde, Hash])[0] == 106 - Code(d[0]) && (Invert(Text(d)) + [Tilde, Hash])[1..] == Invert(Text(d[1..])) + [Tilde, Hash]
  {}

  lemma InvertStarts(s: seq<int>)
    requires |s| > 0
    ensures (Invert(s) + [Tilde, Hash])[0] == 106 - s[0] && (Invert(s) + [Tilde, Hash])[1..] == Invert(s[1..]) + [Tilde, Hash]
  {}

  lemma LayoutIsInOrder(a: Digits, b: Digits, p: nat)
    requires Smaller(a, b) && |a| >= p && |b| >= p
    ensures Before(Layout(a, p) + [Hash], Layout(b, p) + [Hash])
    ensures Before(Invert(Layout(b, p)) + [Tilde, Hash], Invert(Layout(a, p)) + [Tilde, Hash])
  {
    if p == 0 { TextIsInOrder(a, b); }
    else {
      var x, y := Layout(a, p), Layout(b, p);
      assert (x + [Hash])[1..] == x[1..] + [Hash] && (y + [Hash])[1..] == y[1..] + [Hash];
      InvertStarts(x); InvertStarts(y);
      if a[0] == b[0] {
        if p > 1 {
          LayoutIsInOrder(a[1..], b[1..], p - 1);
          assert x[1..] == Layout(a[1..], p - 1) && y[1..] == Layout(b[1..], p - 1);
        } else {
          var s, t := a[1..], b[1..];
          assert |t| > 0;
          assert y[1..] == [Point] + Text(t);
          InvertStarts(y[1..]);
          assert y[1..][1..] == Text(t);
          assert (y[1..] + [Hash])[1..] == Text(t) + [Hash];
          if |s| == 0 {
            assert x[1..] == [];
          } else {
            assert x[1..] == [Point] + Text(s);
            InvertStarts(x[1..]);
            assert x[1..][1..] == Text(s);
            assert (x[1..] + [Hash])[1..] == Text(s) + [Hash];
            TextIsInOrder(s, t);
          }
        }
      }
    }
  }

  lemma PowerGrows(a: nat, b: nat)
    requires a <= b
    ensures 1 <= Power(a) <= Power(b)
  { if a < b { PowerGrows(a, b - 1); } else if a > 0 { PowerGrows(a - 1, a - 1); } }

  // 10^(places-1) <= the digits < 10^places
  lemma WholeIsLarge(d: Digits, n: nat)
    requires 0 < |d| <= n && d[0] != 0
    ensures Power(n - 1) <= Whole(d, n) < Power(n)
  {
    WholeIsLess(d, n);
    Multiply(1, d[0], Power(n - 1));
  }

  lemma Times(a: nat, b: nat, c: nat, d: nat)
    requires a <= b && c <= d
    ensures a * c <= b * d
  { Multiply(a, b, c); assert b * c <= b * d by { Multiply(c, d, b); } }

  lemma MultiplyLess(a: nat, b: nat, c: nat)
    requires a < b && c > 0
    ensures a * c < b * c
  {
    Multiply(a + 1, b, c);
    assert (a + 1) * c == a * c + c;
  }

  lemma Ten(a: nat, b: nat) ensures (10 * a) * b == a * (10 * b) {}

  // A higher power of ten is larger, whatever the digits
  lemma LargerExponent(a: Digits, b: Digits, x: nat, y: nat, n: nat)
    requires 0 < |a| <= n && 0 < |b| <= n && a[0] != 0 && b[0] != 0 && x < y
    ensures Whole(a, n) * Power(x) < Whole(b, n) * Power(y)
  {
    WholeIsLarge(a, n); WholeIsLarge(b, n);
    PowerGrows(x + 1, y); PowerGrows(0, x);
    var v, w, p, q, top := Whole(a, n), Whole(b, n), Power(x), Power(y), Power(n - 1);
    assert Power(n) == 10 * top && Power(x + 1) == 10 * p;
    hide Power(), Whole();
    MultiplyLess(v, 10 * top, p);
    Ten(top, p);
    Times(top, w, 10 * p, q);
  }

  lemma Positive(d: Digits, n: nat, x: nat)
    requires 0 < |d| <= n && d[0] != 0
    ensures Whole(d, n) * Power(x) > 0
  {
    WholeIsLarge(d, n); PowerGrows(0, n - 1); PowerGrows(0, x);
    Times(1, Whole(d, n), 1, Power(x));
  }

  // A smaller size sorts first, and so do smaller digits if the size is the same
  lemma SizesSortInOrder(a: Number, b: Number, low: int, n: nat)
    requires IsValid(a) && IsValid(b) && low <= a.exponent && low <= b.exponent && |a.digits| <= n && |b.digits| <= n
    requires Whole(a.digits, n) * Power(a.exponent - low) < Whole(b.digits, n) * Power(b.exponent - low)
    ensures a.exponent < b.exponent || (a.exponent == b.exponent && Smaller(a.digits, b.digits))
  {
    if a.exponent > b.exponent { LargerExponent(b.digits, a.digits, b.exponent - low, a.exponent - low, n); }
    if a.exponent == b.exponent {
      var v, w := Whole(a.digits, n), Whole(b.digits, n);
      if v >= w { Multiply(w, v, Power(a.exponent - low)); }
      SmallerIfWholeIs(a.digits, b.digits, n);
    }
  }

  lemma BeforeAfterTwo(x: seq<int>, y: seq<int>, a: int, b: int, c: int, s: seq<int>, t: seq<int>)
    requires x == [a, b] + s && y == [a, c] + t && (b < c || (b == c && Before(s, t)))
    ensures Before(x, y)
  {
    assert x[1..] == [b] + s && y[1..] == [c] + t;
    assert x[1..][1..] == s && y[1..][1..] == t;
  }

  lemma NumbersSortInOrder(a: Number, b: Number, low: int, n: nat, places: int -> nat)
    requires IsValid(a) && IsValid(b) && low <= a.exponent && low <= b.exponent && |a.digits| <= n && |b.digits| <= n
    // Every digit before the point is written
    requires |a.digits| >= places(a.exponent) && |b.digits| >= places(b.exponent)
    requires IsLess(a, b, low, n)
    ensures Before(Encode(a, places), Encode(b, places))
  {
    Positive(a.digits, n, a.exponent - low); Positive(b.digits, n, b.exponent - low);
    var x, y := Encode(a, places), Encode(b, places);
    var s, t := Layout(a.digits, places(a.exponent)), Layout(b.digits, places(b.exponent));
    if a.negative && b.negative {
      SizesSortInOrder(b, a, low, n);
      if a.exponent == b.exponent { LayoutIsInOrder(b.digits, a.digits, places(a.exponent)); }
      BeforeAfterTwo(x, y, 49, 32767 - a.exponent, 32767 - b.exponent, Invert(s) + [Tilde, Hash], Invert(t) + [Tilde, Hash]);
    } else if !a.negative && !b.negative {
      SizesSortInOrder(a, b, low, n);
      if a.exponent == b.exponent { LayoutIsInOrder(a.digits, b.digits, places(a.exponent)); }
      BeforeAfterTwo(x, y, 51, 32767 + a.exponent, 32767 + b.exponent, s + [Hash], t + [Hash]);
    } else {
      assert a.negative;
    }
  }

  // Without the ~, -1.5 came after -1
  lemma TildeIsNeeded()
    ensures !Before(Invert([49, 46, 53]) + [Hash], Invert([49]) + [Hash])
    ensures Before(Invert([49, 46, 53]) + [Tilde, Hash], Invert([49]) + [Tilde, Hash])
  {
    var x := Invert([49, 46, 53]);
    var y := Invert([49]);
    assert (x + [Hash])[1..] == [60, 53, Hash] && (y + [Hash])[1..] == [Hash];
    assert (x + [Tilde, Hash])[1..] == [60, 53, Tilde, Hash] && (y + [Tilde, Hash])[1..] == [Tilde, Hash];
  }

  // With the layout that ships, for each kind of number
  lemma ShippedNumbersSortInOrder(kind: Kind, a: Number, b: Number, low: int, n: nat)
    requires IsValid(a) && IsValid(b) && low <= a.exponent && low <= b.exponent && |a.digits| <= n && |b.digits| <= n
    requires |a.digits| >= DigitsBeforePoint(kind, a.exponent) && |b.digits| >= DigitsBeforePoint(kind, b.exponent)
    requires IsLess(a, b, low, n)
    ensures var places := e => DigitsBeforePoint(kind, e); Before(Encode(a, places), Encode(b, places))
  {
    NumbersSortInOrder(a, b, low, n, e => DigitsBeforePoint(kind, e));
  }

  lemma ExponentReadsBack(isNegative: bool, exponent: int)
    ensures ExponentOf(isNegative, SizeOf(isNegative, exponent)) == exponent
  {}
}
