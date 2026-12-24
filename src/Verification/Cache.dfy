// The cache in CachedRDFTripleStore, for one item or one query, shared by any number of concurrent reads and writes in
// one scope. Other processes write to the store as well, and a read that is not consistent can return any earlier value,
// as in DynamoDB.
//
// The values are numbered in the order that they are written. The theorem is that a call never returns a value older
// than one that the scope had already been given, or that was there when a write in the scope finished, whether or not
// that write succeeded. Queries by partition use an index that cannot be read consistently, so it is not true of those.
module Cache {
  datatype Option<+T> = None | Some(value: T)

  // forgetsWhenUnsure: if anything else finished during a read, neither value is kept.
  // insists: what the scope has read or written before is only read from the store consistently.
  // forgetsOnFailure: a write that fails is treated as one that succeeds.
  datatype Design = Design(forgetsWhenUnsure: bool, insists: bool, forgetsOnFailure: bool)

  datatype Process =
    | Idle
    | Reading(consistent: bool, began: nat, ghost floor: nat)  // began is the state at that time, and floor what was seen
    | HasRead(began: nat, value: nat, ghost floor: nat)
    | HasWritten(ok: bool)

  datatype State = State(
    value: nat,                           // in the store
    cached: Option<nat>,
    state: nat,                           // replaced by a new one in the C#, and 0 here is null there
    processes: map<nat, Process>,
    ghost seen: nat,                      // the newest value that the scope knows of
    ghost safe: bool)                     // whether every call so far returned what the theorem says

  ghost predicate Init(s: State) { s.cached.None? && s.state == 0 && s.seen == 0 && s.processes == map[] && s.safe }

  function At(s: State, p: nat): Process { if p in s.processes then s.processes[p] else Idle }
  function Put(s: State, p: nat, process: Process): State { s.(processes := s.processes[p := process]) }
  ghost function Max(a: nat, b: nat): nat { if a > b then a else b }

  datatype Step =
    | OtherProcessWrites
    | ReadCached
    | BeginRead(p: nat, consistent: bool)
    | Read(p: nat, value: nat)
    | Remember(p: nat)
    | Write(p: nat, ok: bool)
    | FinishWrite(p: nat)

  ghost predicate Next(d: Design, s: State, step: Step, t: State) {
    match step
      case OtherProcessWrites => t == s.(value := s.value + 1)
      case ReadCached =>
        s.cached.Some? && t == s.(seen := Max(s.seen, s.cached.value), safe := s.safe && s.seen <= s.cached.value)
      case BeginRead(p, consistent) =>
        && At(s, p).Idle?
        && t == Put(s, p, Reading(consistent || (d.insists && s.state != 0), s.state, s.seen))
      case Read(p, value) =>
        && At(s, p).Reading?
        && value <= s.value
        && (At(s, p).consistent ==> value == s.value)
        && t == Put(s, p, HasRead(At(s, p).began, value, At(s, p).floor))
      case Remember(p) =>
        && At(s, p).HasRead?
        && var r := At(s, p);
           var u := Put(s, p, Idle).(seen := Max(s.seen, r.value), safe := s.safe && r.floor <= r.value);
           t == if s.cached == Some(r.value) then u
                else u.(state := s.state + 1, cached := if d.forgetsWhenUnsure && r.began != s.state then None else Some(r.value))
      // One that fails may or may not have been made
      case Write(p, ok) =>
        && At(s, p).Idle?
        && (t == Put(s, p, HasWritten(ok)).(value := s.value + 1) || (!ok && t == Put(s, p, HasWritten(ok))))
      case FinishWrite(p) =>
        && At(s, p).HasWritten?
        && t == if At(s, p).ok || d.forgetsOnFailure
                then Put(s, p, Idle).(seen := s.value, state := s.state + 1, cached := None)
                else Put(s, p, Idle).(seen := s.value)
  }

  ghost predicate Inv(s: State) {
    && s.safe
    && s.seen <= s.value
    && (s.cached.Some? ==> s.cached.value == s.seen)
    && (s.state == 0 ==> s.seen == 0 && s.cached.None?)
    && forall p <- s.processes ::
        && (s.processes[p].Reading? ==>
            var r := s.processes[p];
            r.floor <= s.seen && r.began <= s.state && (r.consistent || r.floor == 0) && (r.began == s.state ==> r.floor == s.seen))
        && (s.processes[p].HasRead? ==>
            var r := s.processes[p];
            r.floor <= r.value <= s.value && r.began <= s.state && (r.began == s.state ==> r.floor == s.seen))
  }

  const Fixed := Design(true, true, true)

  ghost predicate IsRun(d: Design, states: seq<State>, steps: seq<Step>) {
    && |states| == |steps| + 1
    && Init(states[0])
    && forall i | 0 <= i < |steps| :: Next(d, states[i], steps[i], states[i + 1])
  }

  lemma FixedIsSafe(states: seq<State>, steps: seq<Step>)
    requires IsRun(Fixed, states, steps)
    ensures forall s <- states :: s.safe
  {
    forall i | 0 <= i < |states| ensures states[i].safe { Holds(states, steps, i); }
  }

  lemma Holds(states: seq<State>, steps: seq<Step>, i: nat)
    requires IsRun(Fixed, states, steps) && i < |states|
    ensures Inv(states[i])
  {
    if i > 0 {
      Holds(states, steps, i - 1);
      StepKeeps(states[i - 1], steps[i - 1], states[i]);
    }
  }

  lemma StepKeeps(s: State, step: Step, t: State)
    requires Inv(s) && Next(Fixed, s, step, t)
    ensures Inv(t)
  {
  }

  // Bug 60: a read that began before a write puts the old value back after it
  lemma SlowReadHidesAWrite() returns (states: seq<State>, steps: seq<Step>)
    ensures IsRun(Design(false, true, true), states, steps) && !states[|states| - 1].safe
  {
    var s0 := State(0, None, 0, map[], 0, true);
    var s1 := Put(s0, 0, Reading(false, 0, 0));
    var s2 := Put(s1, 0, HasRead(0, 0, 0));
    var s3 := Put(s2, 1, HasWritten(true)).(value := 1);
    var s4 := Put(s3, 1, Idle).(seen := 1, state := 1);
    var s5 := Put(s4, 0, Idle).(state := 2, cached := Some(0));
    var s6 := s5.(safe := false);
    states := [s0, s1, s2, s3, s4, s5, s6];
    steps := [BeginRead(0, false), Read(0, 0), Write(1, true), FinishWrite(1), Remember(0), ReadCached];
  }

  // Bug 58: a write fails because the cached value is out of date, but it stays cached
  lemma FailedWriteKeepsAnOldValue() returns (states: seq<State>, steps: seq<Step>)
    ensures IsRun(Design(true, true, false), states, steps) && !states[|states| - 1].safe
  {
    var s0 := State(0, None, 0, map[], 0, true);
    var s1 := Put(s0, 0, Reading(false, 0, 0));
    var s2 := Put(s1, 0, HasRead(0, 0, 0));
    var s3 := Put(s2, 0, Idle).(state := 1, cached := Some(0));
    var s4 := s3.(value := 1);
    var s5 := Put(s4, 0, HasWritten(false));
    var s6 := Put(s5, 0, Idle).(seen := 1);
    var s7 := s6.(safe := false);
    states := [s0, s1, s2, s3, s4, s5, s6, s7];
    steps := [BeginRead(0, false), Read(0, 0), Remember(0), OtherProcessWrites, Write(0, false), FinishWrite(0), ReadCached];
  }

  // Bug 129: after a write, a read that is not consistent returns the value before it
  lemma ReadMissesAWrite() returns (states: seq<State>, steps: seq<Step>)
    ensures IsRun(Design(true, false, true), states, steps) && !states[|states| - 1].safe
  {
    var s0 := State(0, None, 0, map[], 0, true);
    var s1 := Put(s0, 0, HasWritten(true)).(value := 1);
    var s2 := Put(s1, 0, Idle).(seen := 1, state := 1);
    var s3 := Put(s2, 0, Reading(false, 1, 1));
    var s4 := Put(s3, 0, HasRead(1, 0, 1));
    var s5 := Put(s4, 0, Idle).(state := 2, cached := Some(0), safe := false);
    states := [s0, s1, s2, s3, s4, s5];
    steps := [Write(0, true), FinishWrite(0), BeginRead(0, false), Read(0, 0), Remember(0)];
  }
}
