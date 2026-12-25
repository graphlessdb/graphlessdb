using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.ExceptionServices;
using System.Runtime.Loader;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Faults;

/// <summary>What one test reaches, and how long it takes.</summary>
internal sealed record Reached(string Test, double Milliseconds, int[] Faults);

/// <summary>Runs MSTest's tests in this process. It is started with the dependencies of the tests, so does not refer to MSTest.</summary>
internal static class Runner
{
    private sealed record Test(string Name, Type Type, MethodInfo Method, object?[]? Data);

    private static List<FieldInfo> _current = [];
    private static List<FieldInfo> _reached = [];

    // names: the start of the full names of the tests, or parts of them if they begin with ~, or all but those if they begin with !
    public static int Reach(string dll, string output, string names)
    {
        var results = new List<Reached>();
        foreach (var test in Load(dll, names.Split('+', StringSplitOptions.RemoveEmptyEntries)))
        {
            _reached.ForEach(f => Array.Clear((int[])f.GetValue(null)!));
            var watch = Stopwatch.StartNew();
            var error = RunTest(test, 120000);
            if (error is TimeoutException)
            {
                Console.WriteLine($"timed out without a fault: {test.Name}");
                Environment.Exit(3);
            }

            if (error != null)
            {
                Console.WriteLine($"fails without a fault: {test.Name}: {error.GetType().Name} {error.Message.Split('\n')[0]}");
                continue;
            }

            // Only once for each number, although each project has its own switch
            results.Add(new Reached(test.Name, watch.Elapsed.TotalMilliseconds, [.. _reached
                .SelectMany(f => ((int[])f.GetValue(null)!).Select((n, i) => n != 0 ? i : -1)).Where(i => i >= 0).Distinct()]));
        }

        File.WriteAllText(output, JsonSerializer.Serialize(results));
        Console.WriteLine($"{results.Count} tests");
        Environment.Exit(0);
        return 0;
    }

    // Writes a line for each fault: its number, and the test that noticed or nothing. Stops early, for a new process to go on, if anything could be left over.
    public static int Run(string dll, string reach, string output, int[] faults)
    {
        var tests = Load(dll, []).ToDictionary(t => t.Name);
        var reached = JsonSerializer.Deserialize<List<Reached>>(File.ReadAllText(reach))!;
        var fromStart = int.TryParse(Environment.GetEnvironmentVariable("GRAPHLESSDB_FAULT"), out var _);
        foreach (var fault in faults)
        {
            var noticed = "";
            var isSpoilt = false;
            foreach (var test in reached.Where(r => fromStart || r.Faults.Contains(fault)).OrderBy(r => r.Milliseconds))
            {
                _current.ForEach(f => f.SetValue(null, fault));
                var error = RunTest(tests[test.Test], (int)(3000 + (10 * test.Milliseconds)));
                _current.ForEach(f => f.SetValue(null, -1));
                if (error != null)
                {
                    noticed = $"{test.Test}: {error.GetType().Name}";
                    isSpoilt = error is TimeoutException || (!fromStart && RunTest(tests[test.Test], 60000) != null);
                    break;
                }
            }

            File.AppendAllText(output, $"{fault}\t{noticed}\n");
            if (isSpoilt)
            {
                Environment.Exit(4);
            }
        }

        Environment.Exit(0);
        return 0;
    }

    private static List<Test> Load(string dll, string[] names)
    {
        var folder = Path.GetDirectoryName(Path.GetFullPath(dll))!;
        AssemblyLoadContext.Default.Resolving += (context, name) =>
            File.Exists(Path.Combine(folder, name.Name + ".dll")) ? context.LoadFromAssemblyPath(Path.Combine(folder, name.Name + ".dll")) : null;
        Directory.SetCurrentDirectory(folder);
        var assembly = AssemblyLoadContext.Default.LoadFromAssemblyPath(Path.GetFullPath(dll));
        foreach (var file in Directory.GetFiles(folder, "GraphlessDB*.dll"))
        {
            var type = AssemblyLoadContext.Default.LoadFromAssemblyName(new AssemblyName(Path.GetFileNameWithoutExtension(file))).GetType("GraphlessDBFaults");
            if (type != null)
            {
                _current.Add(type.GetField("Current")!);
                _reached.Add(type.GetField("Reached")!);
            }
        }

        var tests = new List<Test>();
        foreach (var type in assembly.GetTypes().Where(t => !t.IsAbstract && Has(t, "TestClassAttribute")).OrderBy(t => t.FullName))
        {
            foreach (var method in type.GetMethods().Where(m => Has(m, "TestMethodAttribute") && !Has(m, "IgnoreAttribute")).OrderBy(m => m.Name))
            {
                var name = $"{type.FullName}.{method.Name}";
                if (names.Any(n => n.StartsWith('!') && name.Contains(n[1..], StringComparison.Ordinal))
                    || (names.Any(n => !n.StartsWith('!')) && !names.Any(n => n.StartsWith('~') ? name.Contains(n[1..], StringComparison.Ordinal) : name == n)))
                {
                    continue;
                }

                var sources = method.GetCustomAttributes(true).Where(a => a.GetType().GetInterfaces().Any(i => i.Name == "ITestDataSource")).ToList();
                var data = sources.SelectMany(s => GetData(s, method)).ToList();
                tests.AddRange(sources.Count == 0 ? [new Test(name, type, method, null)] : data.Select((d, i) => new Test($"{name}#{i}", type, method, d)));
            }
        }

        return tests;
    }

    private static IEnumerable<object?[]> GetData(object source, MethodInfo method)
    {
        if (source.GetType().Name != "DynamicDataAttribute")
        {
            return (IEnumerable<object?[]>)source.GetType().GetMethod("GetData")!.Invoke(source, [method])!;
        }

        // This attribute only works in MSTest's own runner, so find the member it names
        var arguments = method.CustomAttributes.Single(a => a.AttributeType.Name == "DynamicDataAttribute").ConstructorArguments;
        var type = arguments.Select(a => a.Value).OfType<Type>().FirstOrDefault() ?? method.DeclaringType!;
        const BindingFlags Any = BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;
        var name = (string)arguments[0].Value!;
        return (IEnumerable<object?[]>)(type.GetProperty(name, Any)?.GetValue(null) ?? type.GetMethod(name, Any)!.Invoke(null, []))!;
    }

    private static bool Has(MemberInfo member, string attribute)
    {
        return member.GetCustomAttributes(true).Any(a => IsNamed(a.GetType(), attribute));
    }

    private static bool IsNamed(Type? type, string name)
    {
        return type != null && (type.Name == name || IsNamed(type.BaseType, name));
    }

    private static Type? _contextType;

    // MSTest's class is abstract, so this makes one that does nothing but hold a source of cancellation
    private static object MakeContext(Type type)
    {
        lock (Initialized)
        {
            if (_contextType == null)
            {
                var made = AssemblyBuilder.DefineDynamicAssembly(new AssemblyName("Context"), AssemblyBuilderAccess.Run)
                    .DefineDynamicModule("Context").DefineType("Context", TypeAttributes.Public, type);
                foreach (var method in type.GetMethods(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic).Where(m => m.IsAbstract))
                {
                    var body = made.DefineMethod(
                        method.Name, (method.Attributes & ~MethodAttributes.Abstract & ~MethodAttributes.NewSlot) | MethodAttributes.Virtual,
                        method.ReturnType, [.. method.GetParameters().Select(p => p.ParameterType)]).GetILGenerator();
                    if (method.ReturnType != typeof(void))
                    {
                        var result = body.DeclareLocal(method.ReturnType);
                        body.Emit(OpCodes.Ldloc, result);
                    }

                    body.Emit(OpCodes.Ret);
                }

                _contextType = made.CreateType();
            }
        }

        var context = Activator.CreateInstance(_contextType)!;
        type.GetProperty("CancellationTokenSource")!.SetValue(context, new CancellationTokenSource());
        return context;
    }

    private static readonly HashSet<Type> Initialized = [];

    // Its error, or null if it passed. One that has not finished in time is left running.
    private static Exception? RunTest(Test test, int milliseconds)
    {
        var task = Task.Factory.StartNew(() => RunAsync(test), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();
        try
        {
            return task.Wait(milliseconds) ? null : new TimeoutException();
        }
        catch (AggregateException e)
        {
            return e.InnerException;
        }
    }

    private static async Task RunAsync(Test test)
    {
        if (Initialized.Add(test.Type))
        {
            foreach (var method in test.Type.GetMethods(BindingFlags.Public | BindingFlags.Static | BindingFlags.FlattenHierarchy).Where(m => Has(m, "ClassInitializeAttribute")))
            {
                await InvokeAsync(method, null, [null]);
            }
        }

        var instance = Activator.CreateInstance(test.Type);
        var context = test.Type.GetProperty("TestContext");
        context?.SetValue(instance, MakeContext(context.PropertyType));
        var expected = test.Method.GetCustomAttributes(true).FirstOrDefault(a => a.GetType().Name == "ExpectedExceptionAttribute");
        try
        {
            foreach (var method in test.Type.GetMethods().Where(m => Has(m, "TestInitializeAttribute")))
            {
                await InvokeAsync(method, instance, []);
            }

            await InvokeAsync(test.Method, instance, Fill(test.Method, test.Data ?? []));
        }
        catch (Exception e) when (expected != null)
        {
            var type = (Type)expected.GetType().GetProperty("ExceptionType")!.GetValue(expected)!;
            if (e.GetType() == type || ((bool)expected.GetType().GetProperty("AllowDerivedTypes")!.GetValue(expected)! && type.IsInstanceOfType(e)))
            {
                return;
            }

            throw;
        }
        finally
        {
            foreach (var method in test.Type.GetMethods().Where(m => Has(m, "TestCleanupAttribute")))
            {
                await InvokeAsync(method, instance, []);
            }

            (instance as IDisposable)?.Dispose();
        }

        if (expected != null)
        {
            throw new InvalidOperationException("Nothing was thrown");
        }
    }

    private static object?[] Fill(MethodInfo method, object?[] data)
    {
        var parameters = method.GetParameters();
        return [.. parameters.Select((p, i) => i < data.Length
            ? data[i] is { } value && !p.ParameterType.IsInstanceOfType(value) && value is IConvertible && !p.ParameterType.IsEnum && Nullable.GetUnderlyingType(p.ParameterType) == null
                ? Convert.ChangeType(value, p.ParameterType, System.Globalization.CultureInfo.InvariantCulture)
                : data[i]
            : p.DefaultValue)];
    }

    private static async Task InvokeAsync(MethodInfo method, object? instance, object?[] arguments)
    {
        try
        {
            if (method.Invoke(instance, arguments) is Task task)
            {
                await task;
            }
        }
        catch (TargetInvocationException e)
        {
            ExceptionDispatchInfo.Throw(e.InnerException!);
        }
    }
}
