// How the expressions in a request are changed so that it can be applied to an
// item that the transaction has locked.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which
// VersionedItemStore calls. Expressions.dfy proves it right.
module ExpressionDecision {
  predicate IsWordChar(c: char) {
    'a' <= c <= 'z' || 'A' <= c <= 'Z' || '0' <= c <= '9' || c == '_' || c == '#' || c == ':'
  }

  function WordLength(s: string): (n: nat)
    ensures n <= |s|
    ensures forall i | 0 <= i < n :: IsWordChar(s[i])
    ensures n < |s| ==> !IsWordChar(s[n])
  {
    if |s| == 0 || !IsWordChar(s[0]) then 0 else 1 + WordLength(s[1..])
  }

  // Splits an expression into words, and single characters between them. Names and
  // values, such as #name and :value, are words. Joining them gives the expression.
  function Tokens(s: string): (ts: seq<string>)
    ensures forall t <- ts :: |t| > 0
    decreases |s|
  {
    if |s| == 0 then []
    else
      var n := if IsWordChar(s[0]) then WordLength(s) else 1;
      [s[..n]] + Tokens(s[n..])
  }

  function Join(ts: seq<string>): string {
    if |ts| == 0 then "" else ts[0] + Join(ts[1..])
  }

  // Whether a word followed by these tokens is a function, such as size(a)
  predicate IsCall(rest: seq<string>) {
    if |rest| == 0 then false
    else if rest[0] == " " then IsCall(rest[1..])
    else rest[0] == "("
  }

  // An attribute can have any name, but only one that is a word can be in an expression
  predicate IsWord(t: string) { |t| > 0 && forall i | 0 <= i < |t| :: IsWordChar(t[i]) }

  function HideTokens(ts: seq<string>, names: seq<string>, missing: string): (r: seq<string>)
    ensures |r| == |ts|
  {
    if |ts| == 0 then []
    else [if ts[0] in names && IsWord(ts[0]) && !IsCall(ts[1..]) then missing else ts[0]] + HideTokens(ts[1..], names, missing)
  }

  // Locking an item that does not exist creates a row containing only its key. A
  // condition must not see that, so every mention of the key is replaced by the
  // name of an attribute that no item has.
  function HideKey(condition: string, names: seq<string>, missing: string): string {
    Join(HideTokens(Tokens(condition), names, missing))
  }

  // Whether an expression contains a word, such as #name. DynamoDB rejects a request
  // that defines names it does not use.
  predicate Mentions(expression: string, word: string) { word in Tokens(expression) }

  // A condition on an item that is locked, the names in it that are no longer used by the
  // request, and whether it now mentions the missing attribute
  datatype Hidden = Hidden(condition: string, unused: seq<string>, mentionsMissing: bool)

  // names are those of the key, and placeholders are the names in the request that stand for them
  function Hide(transient: bool, condition: string, update: string, names: seq<string>, placeholders: seq<string>, missing: string): Hidden {
    if !transient || condition == "" then Hidden(condition, [], false)
    else
      var hidden := HideKey(condition, names + placeholders, missing);
      Hidden(hidden, Unmentioned(update, placeholders), Mentions(hidden, missing))
  }

  function Unmentioned(expression: string, words: seq<string>): (r: seq<string>)
    ensures forall w :: w in r <==> w in words && !Mentions(expression, w)
  {
    if |words| == 0 then []
    else (if Mentions(expression, words[0]) then [] else [words[0]]) + Unmentioned(expression, words[1..])
  }

  function Upper(s: string): string {
    if |s| == 0 then ""
    else [if 'a' <= s[0] <= 'z' then s[0] - 'a' + 'A' else s[0]] + Upper(s[1..])
  }

  predicate IsSet(token: string) { |token| == 3 && Upper(token) == "SET" }

  // The position of the SET keyword, or the number of tokens if there is none.
  // SET is a reserved word, so it cannot be the name of an attribute.
  function SetIndex(ts: seq<string>): (i: nat)
    ensures i <= |ts|
    ensures i < |ts| ==> IsSet(ts[i])
    ensures forall j | 0 <= j < i :: !IsSet(ts[j])
  {
    if |ts| == 0 || IsSet(ts[0]) then 0 else 1 + SetIndex(ts[1..])
  }

  // Adds an assignment to an update, which may have only one SET clause.
  function AddAssignment(update: string, assignment: string): string {
    var ts := Tokens(update);
    var i := SetIndex(ts);
    if i < |ts| then Join(ts[..i + 1]) + " " + assignment + "," + Join(ts[i + 1..])
    else if |update| == 0 then "SET " + assignment
    else update + " SET " + assignment
  }

  // Both conditions must hold. The brackets matter if either contains OR.
  function Both(ours: string, theirs: string): string {
    if |theirs| == 0 then ours else "(" + ours + ") AND (" + theirs + ")"
  }
}
