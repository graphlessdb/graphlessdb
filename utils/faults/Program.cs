// Shows whether the tests notice deliberate faults in the C#. See utils/run-faults.sh.
//
//   add ROOT FILE...            puts faults that can be switched on into the files, which are in a copy of src, and builds it
//   reach TESTS.dll OUT NAMES   says which faults each test reaches
//   run TESTS.dll REACH OUT N.. switches on each fault in turn, and runs the tests that reach it until one fails
using System;
using System.Linq;

namespace GraphlessDB.Faults;

internal static class Program
{
    private static int Main(string[] args) => args[0] switch
    {
        "add" => Adder.Run(args[1], args[2..]),
        "reach" => Runner.Reach(args[1], args[2], args.Length > 3 ? args[3] : ""),
        "run" => Runner.Run(args[1], args[2], args[3], [.. args[4..].Select(int.Parse)]),
        _ => 2,
    };
}
