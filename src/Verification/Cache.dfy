// The cache in CachedRDFTripleStore, for one item, shared by any number of concurrent
// reads and writes in one scope. Other processes write to the store as well.
//
// The values of the item are numbered in the order that they are written. The theorem is
// that once a write has finished, whether or not it succeeded, the cache never returns a
// value older than the one that it found.
module Cache {
  datatype Option<+T> = None | Some(value: T)

  // checksForWrites: a read is not cached if a write has finished since it began.
  // forgetsOnFailure: a write that fails removes the item from the cache too.
  datatype Design = Design(checksForWrites: bool, forgetsOnFailure: bool)

  datatype Process =
    | Idle
    | Reading(finished: nat)              // the number of writes that had finished by then
    | HasRead(finished: nat, value: nat)
    | HasWritten(ok: bool)

  datatype State = State(
    value: nat,                           // in the store
    cached: Option<nat>,
    finished: nat,                        // _finishedWrites in the C#
    processes: map<nat, Process>,
    ghost known: nat)                     // the value when the last write to finish did so

  ghost predicate Init(s: State) { s.cached.None? && s.finished == 0 && s.known == 0 && s.processes == map[] }

  function At(s: State, p: nat): Process { if p in s.processes then s.processes[p] else Idle }
  function Put(s: State, p: nat, process: Process): State { s.(processes := s.processes[p := process]) }

  datatype Step = OtherProcessWrites | BeginRead(p: nat) | Read(p: nat) | Remember(p: nat) | Write(p: nat, ok: bool) | FinishWrite(p: nat)

  ghost predicate Next(d: Design, s: State, step: Step, t: State) {
    match step
      case OtherProcessWrites => t == s.(value := s.value + 1)
      case BeginRead(p) => At(s, p).Idle? && t == Put(s, p, Reading(s.finished))
      case Read(p) => At(s, p).Reading? && t == Put(s, p, HasRead(At(s, p).finished, s.value))
      case Remember(p) =>
        && At(s, p).HasRead?
        && t == Put(s, p, Idle).(cached :=
            if d.checksForWrites && At(s, p).finished != s.finished then s.cached else Some(At(s, p).value))
      // One that fails may or may not have been made
      case Write(p, ok) =>
        && At(s, p).Idle?
        && (t == Put(s, p, HasWritten(ok)).(value := s.value + 1) || (!ok && t == Put(s, p, HasWritten(ok))))
      case FinishWrite(p) =>
        && At(s, p).HasWritten?
        && t == Put(s, p, Idle).(
            finished := s.finished + 1,
            known := s.value,
            cached := if At(s, p).ok || d.forgetsOnFailure then None else s.cached)
  }

  ghost predicate Safe(s: State) { s.cached.Some? ==> s.known <= s.cached.value <= s.value }

  ghost predicate Inv(s: State) {
    && Safe(s)
    && s.known <= s.value
    && forall p <- s.processes ::
        && (s.processes[p].Reading? ==> s.processes[p].finished <= s.finished)
        && (s.processes[p].HasRead? ==>
            && s.processes[p].finished <= s.finished
            && s.processes[p].value <= s.value
            && (s.processes[p].finished == s.finished ==> s.known <= s.processes[p].value))
  }

  const Fixed := Design(true, true)

  ghost predicate IsRun(d: Design, states: seq<State>, steps: seq<Step>) {
    && |states| == |steps| + 1
    && Init(states[0])
    && forall i | 0 <= i < |steps| :: Next(d, states[i], steps[i], states[i + 1])
  }

  lemma FixedIsSafe(states: seq<State>, steps: seq<Step>)
    requires IsRun(Fixed, states, steps)
    ensures forall s <- states :: Safe(s)
  {
    forall i | 0 <= i < |states| ensures Safe(states[i]) { Holds(states, steps, i); }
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
    ensures IsRun(Design(false, true), states, steps) && !Safe(states[|states| - 1])
  {
    var s0 := State(0, None, 0, map[], 0);
    var s1 := Put(s0, 0, Reading(0));
    var s2 := Put(s1, 0, HasRead(0, 0));
    var s3 := Put(s2, 1, HasWritten(true)).(value := 1);
    var s4 := Put(s3, 1, Idle).(finished := 1, known := 1, cached := None);
    var s5 := Put(s4, 0, Idle).(cached := Some(0));
    states := [s0, s1, s2, s3, s4, s5];
    steps := [BeginRead(0), Read(0), Write(1, true), FinishWrite(1), Remember(0)];
  }

  // Bug 58: a write fails because the cached value is out of date, but it stays cached
  lemma FailedWriteKeepsAnOldValue() returns (states: seq<State>, steps: seq<Step>)
    ensures IsRun(Design(true, false), states, steps) && !Safe(states[|states| - 1])
  {
    var s0 := State(0, None, 0, map[], 0);
    var s1 := Put(s0, 0, Reading(0));
    var s2 := Put(s1, 0, HasRead(0, 0));
    var s3 := Put(s2, 0, Idle).(cached := Some(0));
    var s4 := s3.(value := 1);
    var s5 := Put(s4, 0, HasWritten(false));
    var s6 := Put(s5, 0, Idle).(finished := 1, known := 1);
    states := [s0, s1, s2, s3, s4, s5, s6];
    steps := [BeginRead(0), Read(0), Remember(0), OtherProcessWrites, Write(0, false), FinishWrite(0)];
  }
}
