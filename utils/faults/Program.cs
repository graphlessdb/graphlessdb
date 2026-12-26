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
