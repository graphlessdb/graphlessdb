include "ExpressionDecision.dfy"

// Proofs about ExpressionDecision.dfy, which changes the expressions in requests.
module Expressions {
  import opened ExpressionDecision

  lemma JoinAppend(a: seq<string>, b: seq<string>)
    ensures Join(a + b) == Join(a) + Join(b)
  {
    if |a| == 0 { assert a + b == b; }
    else {
      assert (a + b)[1..] == a[1..] + b;
      JoinAppend(a[1..], b);
    }
  }

  // Nothing is lost by splitting an expression.
  lemma JoinTokens(s: string)
    ensures Join(Tokens(s)) == s
    decreases |s|
  {
    if |s| > 0 {
      var n := if IsWordChar(s[0]) then WordLength(s) else 1;
      JoinTokens(s[n..]);
      assert s == s[..n] + s[n..];
    }
  }

  // Two words are never next to each other, so a word is never split in two.
  lemma TokensAreWholeWords(s: string)
    ensures forall t <- Tokens(s) :: IsWord(t) || |t| == 1
    ensures forall i | 0 <= i < |Tokens(s)| - 1 :: !(IsWord(Tokens(s)[i]) && IsWord(Tokens(s)[i + 1]))
    ensures |s| > 0 ==> |Tokens(s)| > 0 && (IsWord(Tokens(s)[0]) <==> IsWordChar(s[0]))
    decreases |s|
  {
    if |s| > 0 {
      var n := if IsWordChar(s[0]) then WordLength(s) else 1;
      var rest := Tokens(s[n..]);
      TokensAreWholeWords(s[n..]);
      assert Tokens(s) == [s[..n]] + rest;
      if !IsWordChar(s[0]) { assert s[..n][0] == s[0]; assert !IsWord(s[..n]); }
      else { assert IsWord(s[..n]); }
      forall i | 0 <= i < |Tokens(s)| - 1
        ensures !(IsWord(Tokens(s)[i]) && IsWord(Tokens(s)[i + 1]))
      {
        if i == 0 { assert Tokens(s)[1] == rest[0]; }
        else { assert Tokens(s)[i] == rest[i - 1] && Tokens(s)[i + 1] == rest[i]; }
      }
      forall t <- Tokens(s) ensures IsWord(t) || |t| == 1 {
        if t != s[..n] { assert t in rest; }
      }
    }
  }

  // ---- Conditions -----------------------------------------------------------

  // After hiding the key nothing mentions it, and nothing else is changed.
  lemma KeyIsHidden(ts: seq<string>, names: seq<string>, missing: string)
    ensures var r := HideTokens(ts, names, missing);
      forall i | 0 <= i < |ts| ::
        r[i] == if ts[i] in names && IsWord(ts[i]) && !IsCall(ts[i + 1..]) then missing else ts[i]
  {
    if |ts| > 0 {
      KeyIsHidden(ts[1..], names, missing);
      var r := HideTokens(ts, names, missing);
      forall i | 0 < i < |ts|
        ensures r[i] == HideTokens(ts[1..], names, missing)[i - 1] && ts[i] == ts[1..][i - 1] && ts[i + 1..] == ts[1..][i..]
      {}
    }
  }

  // Hiding names does not change which words are functions.
  lemma CallsAreKept(ts: seq<string>, names: seq<string>, missing: string)
    requires IsWord(missing)
    ensures IsCall(ts) <==> IsCall(HideTokens(ts, names, missing))
  {
    if |ts| > 0 {
      assert !IsWord(" ") by { var c := " "[0]; assert c in " " && !IsWordChar(c); }
      assert !IsWord("(") by { var c := "("[0]; assert c in "(" && !IsWordChar(c); }
      CallsAreKept(ts[1..], names, missing);
      assert HideTokens(ts, names, missing)[1..] == HideTokens(ts[1..], names, missing);
    }
  }

  lemma HideRest(ts: seq<string>, names: seq<string>, missing: string, i: nat)
    requires i <= |ts|
    ensures HideTokens(ts, names, missing)[i..] == HideTokens(ts[i..], names, missing)
  {
    if i > 0 {
      HideRest(ts[1..], names, missing, i - 1);
      assert ts[1..][i - 1..] == ts[i..];
      assert HideTokens(ts, names, missing)[1..] == HideTokens(ts[1..], names, missing);
      assert HideTokens(ts, names, missing)[i..] == HideTokens(ts, names, missing)[1..][i - 1..];
    }
  }

  // The words in a condition that name something in the row
  predicate SeesNothing(ts: seq<string>, row: set<string>) {
    forall i | 0 <= i < |ts| :: !IsCall(ts[i + 1..]) ==> ts[i] !in row
  }

  // So a condition on an item that does not exist means the same once the item is
  // locked. Its row then holds only the key, by any of the names the request has
  // for it, and the condition can see none of it.
  lemma PlaceholderLooksMissing(condition: string, names: seq<string>, missing: string)
    requires IsWord(missing) && missing !in names
    ensures SeesNothing(HideTokens(Tokens(condition), names, missing), set n <- names | IsWord(n))
  {
    var ts := Tokens(condition);
    var r := HideTokens(ts, names, missing);
    KeyIsHidden(ts, names, missing);
    forall i | 0 <= i < |r| && !IsCall(r[i + 1..]) ensures r[i] !in names || !IsWord(r[i]) {
      HideRest(ts, names, missing, i + 1);
      CallsAreKept(ts[i + 1..], names, missing);
    }
  }

  // ---- Updates --------------------------------------------------------------

  // The assignment is put straight after the SET keyword, or in a new SET clause if
  // there is not one, and the rest of the update is unchanged.
  lemma AssignmentIsAdded(update: string, assignment: string)
    ensures var ts := Tokens(update);
      var i := SetIndex(ts);
      if i < |ts| then
        && IsSet(ts[i])
        && update == Join(ts[..i + 1]) + Join(ts[i + 1..])
        && AddAssignment(update, assignment)
             == Join(ts[..i + 1]) + " " + assignment + "," + Join(ts[i + 1..])
      else
        && (forall t <- ts :: !IsSet(t))
        && AddAssignment(update, assignment)
             == update + (if |update| == 0 then "" else " ") + "SET " + assignment
  {
    var ts := Tokens(update);
    var i := SetIndex(ts);
    JoinTokens(update);
    if i < |ts| {
      JoinAppend(ts[..i + 1], ts[i + 1..]);
      assert ts == ts[..i + 1] + ts[i + 1..];
    }
  }

  // DynamoDB accepts its keywords in any case
  lemma SetIsFoundInAnyCase()
    ensures IsSet("SET") && IsSet("set") && IsSet("Set")
    ensures !IsSet("sets") && !IsSet("ADD")
  {
    assert Upper("set") == "SET" && Upper("Set") == "SET" && Upper("SET") == "SET" && Upper("ADD") == "ADD";
  }
}
