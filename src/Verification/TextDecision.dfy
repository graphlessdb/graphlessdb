// How text, keys and numbers are written and sorted, and which partition a node is in.
//
// This is shipped code: utils/run-verification.sh generates C# from it, which Utf8Text, SortableNumber, the
// keys, the predicates and GraphPartitionService call. KeyText.dfy and Numbers.dfy prove what follows from it.
module TextDecision {
  // A unit of a .NET string, which is UTF-16
  newtype Unit = x: int | 0 <= x < 0x10000

  // Small enough for the arithmetic to be fast
  newtype Small = x: int | -0x8000_0000 <= x < 0x8000_0000

  // Puts the units of characters from U+10000 after the rest, which is where their bytes in UTF-8 sort
  function Rank(u: Unit): Small {
    if u < 0xD800 then u as Small else if u < 0xE000 then u as Small + 0x2000 else u as Small - 0x800
  }

  // same: how many units are the same at the start of both texts. a and b: the next unit of each, if it has one
  function CompareText(aLength: Small, bLength: Small, same: Small, a: Unit, b: Unit): Small
    requires 0 <= aLength && 0 <= bLength
  {
    if same == aLength || same == bLength then aLength - bLength else Rank(a) - Rank(b)
  }

  // How much of a text to keep, without splitting a character
  function CutAt(length: Small, limit: Small, splitsACharacter: bool): Small
    requires 0 < limit
  {
    if length <= limit then length else if splitsACharacter then limit - 1 else limit
  }

  // The parts of a key decide in turn, given how each compares
  function CompareInTurn(first: Small, second: Small, third: Small): Small {
    if first != 0 then first else if second != 0 then second else third
  }

  // Whether a predicate has as many parts as its kind does. The value of a property can have more # in it.
  predicate HasParts(count: Small, plain: Small, hasValue: bool)
    requires plain < 100
  {
    if hasValue then count >= plain + 1 else count == plain
  }

  // --- Numbers ---

  datatype Kind = Integer | Decimal | FloatingPoint

  // Whether to write only one digit before the point, as .NET does for very large and small numbers
  predicate IsScientific(kind: Kind, exponent: int) {
    kind.FloatingPoint? && (exponent < -4 || exponent >= 15)
  }

  // How many digits are before the point. If there are none, "0." and any zeros come before the digits.
  function DigitsBeforePoint(kind: Kind, exponent: int): nat {
    if IsScientific(kind, exponent) then 1 else if exponent < 0 then 0 else exponent + 1
  }

  const Middle := 32767

  // The unit after the sign, which is higher for a larger number
  function SizeOf(isNegative: bool, exponent: int): int {
    if isNegative then Middle - exponent else Middle + exponent
  }

  function ExponentOf(isNegative: bool, size: int): int {
    if isNegative then Middle - size else size - Middle
  }

  // --- Partitions ---

  // The size of the remainder in C#, which has the sign of the hash. Dafny's does not.
  function PartitionOf(hash: int, partitionCount: int): (partition: int)
    requires partitionCount > 0
    ensures 0 <= partition < partitionCount
  {
    if hash >= 0 then hash % partitionCount else (-hash) % partitionCount
  }
}
