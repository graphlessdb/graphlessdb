/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Runtime.Loader;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Query;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Analyzers.Tests
{
    /// <summary>
    /// Generates code from schemas, compiles it, loads it, and checks that it has what the schema says.
    /// </summary>
    [TestClass]
    public sealed class GeneratedCodeTests
    {
        private const string Types = """
            public enum Colour { Red, Green }
            public sealed record User(string Id, VersionDetail Version, DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt);
            public sealed record Car(string Id, VersionDetail Version, DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt) : INode(Id, Version, CreatedAt, UpdatedAt, DeletedAt);
            public sealed record UserOwnsCarEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId) : IEdge(CreatedAt, UpdatedAt, DeletedAt, InId, OutId);
            public sealed record UserLikesUserEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId) : IEdge(CreatedAt, UpdatedAt, DeletedAt, InId, OutId);
            public sealed record CarEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId) : IEdge(CreatedAt, UpdatedAt, DeletedAt, InId, OutId);
            """;

        private const string AllKinds = """
            enum Colour {
                Red
                Green
            }
            node User {
                CreatedAt: DateTime
                Code: Id
                Name: String
                Born: DateTime
                Age: Int
                Favourite: Colour
            }
            node Car {
                CreatedAt: DateTime
            }
            edge UserOwnsCar {
                in Owners: User
                out Cars: Car
                Code: Id
                Name: String
                Since: DateTime
                Price: Int
                Paint: Colour
            }
            edge UserLikesUser {
                in LikedBy: User
                out Likes: User
            }
            """;

        private const string Small = "node User {\nCreatedAt: DateTime\n}\nnode Car {\nCreatedAt: DateTime\n}\nedge UserOwnsCar {\nin Owners: User\nout Cars: Car\n}";

        [TestMethod]
        public void EveryKindOfEntityExceptEdgesWithEnums()
        {
            Check(AllKinds.Replace("    Paint: Colour\n", "", StringComparison.Ordinal));
        }

        [TestMethod]
        public void Bug114EdgesCanHaveEnumProperties()
        {
            Check(AllKinds);
        }

        [TestMethod]
        [DataRow("namespace App;", "", "App")]
        [DataRow("namespace App.Data {", "}", "App.Data")]
        [DataRow("namespace App { namespace Data.Graphs {", "} }", "App.Data.Graphs")]
        public void Bug115EveryKindOfNamespaceWorks(string start, string end, string expected)
        {
            CheckAll(Load(Source(start, Graph("Graph", Small), end)), expected, "Graph", Small);
        }

        [TestMethod]
        [DataRow("GraphlessDBSchemaAttribute")]
        [DataRow("GraphlessDB.GraphlessDBSchema")]
        [DataRow("global::GraphlessDB.GraphlessDBSchemaAttribute")]
        [DataRow(" GraphlessDBSchema ")]
        public void Bug116TheAttributeCanHaveItsFullName(string attribute)
        {
            CheckAll(Load(Source("namespace App {", Graph("Graph", Small, attribute), "}")), "App", "Graph", Small);
        }

        [TestMethod]
        public void Bug117ANodeAndAnEdgeCanHaveTheSameName()
        {
            Check("node User {\nCreatedAt: DateTime\n}\nnode Car {\nCreatedAt: DateTime\n}\nedge Car {\nin Drivers: User\nout Drives: Car\n}");
        }

        [TestMethod]
        public void Bug117TwoGraphsCanHaveNodesWithTheSameName()
        {
            var assembly = Load(Source("namespace First {", Graph("Graph", Small), "}") + "namespace Second {" + Types + Graph("Graph", Small) + "}");
            CheckAll(assembly, "First", "Graph", Small);
            CheckAll(assembly, "Second", "Graph", Small);
        }

        [TestMethod]
        public void SeveralSchemasAreOneGraph()
        {
            var first = "node User {\nCreatedAt: DateTime\n}\nnode Car {\nCreatedAt: DateTime\n}";
            var second = "edge UserOwnsCar {\nin Owners: User\nout Cars: Car\n}";
            CheckAll(Load(Source("namespace App {", Attribute(first) + Graph("Graph", second), "}")), "App", "Graph", first + "\n" + second);
        }

        [TestMethod]
        [DataRow("User", "User", "Friends", "Friends", "UserLikesUser", "User.Friends")]
        [DataRow("User", "Car", "Owners", "Cars", "UserLikesUser", "User.Cars")]
        public void Bug120NamesUsedTwiceInDifferentSchemasAreReported(string inNode, string outNode, string inName, string outName, string edge, string expected)
        {
            var second = $"edge {edge} {{\nin {inName}: {inNode}\nout {outName}: {outNode}\n}}";
            var (_, errors) = Generate(Source("namespace App {", Attribute(Small) + Graph("Graph", second), "}"));
            Assert.IsTrue(errors.Contains(expected, StringComparison.Ordinal), errors);
        }

        /// <summary>
        /// All of the text, so that nothing changes without being seen. GeneratedCode.txt is what it should be.
        /// </summary>
        [TestMethod]
        public void EveryLineIsAsExpected()
        {
            GeneratorLogging.SetLoggingLevel(LoggingLevel.Trace);
            var (compilation, errors) = Generate(Source("namespace App {", Graph("Graph", AllKinds + "\nedge Car {\nin Drivers: User\nout Drives: Car\n}"), "}"));
            Assert.AreEqual(string.Empty, errors);
            Assert.AreEqual(LoggingLevel.Fatal, GeneratorLogging.CurrentLevel);
            var actual = string.Concat(compilation.SyntaxTrees
                .Skip(1)
                .OrderBy(t => t.FilePath, StringComparer.Ordinal)
                .Select(t => $"=== {Path.GetFileName(t.FilePath)}\n{t}\n"))
                .ReplaceLineEndings("\n");

            var assembly = typeof(GeneratedCodeTests).Assembly;
            using var reader = new StreamReader(assembly.GetManifestResourceStream(assembly.GetManifestResourceNames().Single(n => n.EndsWith("GeneratedCode.txt", StringComparison.Ordinal)))!);
            var expected = reader.ReadToEnd().ReplaceLineEndings("\n");
            var path = Path.Combine(Path.GetTempPath(), "GeneratedCode.txt");
            if (actual != expected)
            {
                File.WriteAllText(path, actual);
            }

            Assert.IsTrue(actual == expected, $"The generated code has changed. If it should have, replace GeneratedCode.txt with {path}");
        }

        [TestMethod]
        [DoNotParallelize]
        public void Bug152TheCodeIsTheSameInEveryLanguage()
        {
            const string Two = "node Aa {\nCreatedAt: DateTime\n}\nnode Az {\nCreatedAt: DateTime\n}";
            static string GenerateIn(string language)
            {
                var before = CultureInfo.CurrentCulture;
                CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo(language);
                try
                {
                    return string.Join("\n", Generate(Source("namespace App {", Graph("Graph", Two), "}")).Compilation.SyntaxTrees.Select(t => t.ToString()));
                }
                finally
                {
                    CultureInfo.CurrentCulture = before;
                }
            }

            // Danish sorts "Aa" last
            Assert.AreEqual(GenerateIn("en-GB"), GenerateIn("da-DK"));
        }

        [TestMethod]
        public void EveryUseThatCannotWorkIsReported()
        {
            var graph = Graph("Graph", Small);
            Assert.IsTrue(Generate($"using GraphlessDB; {graph}").Errors.Contains("Namespace missing", StringComparison.Ordinal));
            Assert.IsTrue(Generate(Source("namespace App {", Graph("Graph", "node User {\nCreatedAt: DateTime\nName: Text\n}"), "}")).Errors.Contains("'Text' not supported", StringComparison.Ordinal));
            Assert.IsTrue(Generate(Source("namespace App {", Graph("Graph", "node {"), "}")).Errors.Contains("Invalid schema format", StringComparison.Ordinal));

            // The compiler says that it can only be on a class. No code is generated for it
            var (compilation, errors) = Generate(Source("namespace App {", Attribute(Small) + "public enum Other { }", "}"));
            Assert.IsTrue(errors.Contains("CS0592", StringComparison.Ordinal), errors);
            Assert.AreEqual(2, compilation.SyntaxTrees.Count());
        }

        private static void Check(string schema)
        {
            CheckAll(Load(Source("namespace App {", Graph("Graph", schema), "}")), "App", "Graph", schema);
        }

        private static string Attribute(string schema, string attribute = "GraphlessDBSchema")
        {
            return $"[{attribute}(\"\"\"\n{schema}\n\"\"\")]\n";
        }

        private static string Graph(string name, string schema, string attribute = "GraphlessDBSchema")
        {
            return Attribute(schema, attribute) + $"public sealed partial class {name} : IGraph {{ }}\n";
        }

        private static string Source(string start, string graph, string end)
        {
            return $"using System; using GraphlessDB; using GraphlessDB.Domain.Graph; using GraphlessDB.Query; using GraphlessDB.Storage;\n{start}\n{Types}\n{graph}\n{end}\n";
        }

        private static (Compilation Compilation, string Errors) Generate(string source)
        {
            var references = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
                .Split(Path.PathSeparator)
                .Select(path => MetadataReference.CreateFromFile(path));

            var compilation = CSharpCompilation.Create(
                "Generated" + Guid.NewGuid().ToString("N"),
                [CSharpSyntaxTree.ParseText(source)],
                references,
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

            var result = CSharpGeneratorDriver
                .Create(new GraphlessDBSchemaIncrementalSourceGenerator())
                .RunGeneratorsAndUpdateCompilation(compilation, out var output, out var diagnostics)
                .GetRunResult();

            Assert.AreEqual(1, result.Results.Length);
            var errors = output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error);
            return (output, string.Join("\n", diagnostics.Concat(errors)));
        }

        private static Assembly Load(string source)
        {
            var (compilation, errors) = Generate(source);
            Assert.AreEqual(string.Empty, errors);
            using var stream = new MemoryStream();
            Assert.IsTrue(compilation.Emit(stream).Success);
            stream.Position = 0;
            return AssemblyLoadContext.Default.LoadFromStream(stream);
        }

        /// <summary>
        /// Checks that everything the schema says is there, and does what it says.
        /// </summary>
        private static void CheckAll(Assembly assembly, string space, string name, string schemaText)
        {
            var schema = GraphSchemaParser.Default.Parse(space, name, schemaText);
            Type Type(string type)
            {
                return assembly.GetType($"{space}.{type}", throwOnError: true)!;
            }

            string ClassName(Entity e)
            {
                return e is Edge ? e.Name + "Edge" : e.Name;
            }

            var queryable = (IGraphQueryablePropertyService)Activator.CreateInstance(Type($"{name}GraphQueryablePropertyService"))!;
            var options = new GraphEntityTypeNativeServiceOptions();
            Type($"{name}GraphEntityTypeNativeServiceOptionsExtensions").GetMethod($"Add{name}EntityTypeMappings")!.Invoke(null, [options]);
            CollectionAssert.AreEquivalent(
                schema.Entities.Items.Select(ClassName).Select(n => (n, Type(n))).ToList(),
                options.TypeMappings.Select(kv => (kv.Key, kv.Value)).ToList());

            foreach (var entity in schema.Entities.Items)
            {
                var className = ClassName(entity);
                var own = entity.Properties.Items.Select(p => p.Name).ToHashSet();
                foreach (var property in schema.Entities.Items.SelectMany(e => e.Properties.Items).Select(p => p.Name).Append("Other"))
                {
                    Assert.AreEqual(own.Contains(property), queryable.IsQueryableProperty(className, property), $"{className}.{property}");
                }

                var id = entity is Node ? new[] { ("Id", typeof(OrderDirection?)) } : [];
                CollectionAssert.AreEquivalent(
                    id.Concat(own.Select(p => (p, typeof(OrderDirection?)))).ToList(),
                    Properties(Type(className + "Order")));

                id = entity is Node ? [("Id", typeof(IdFilter))] : [];
                CollectionAssert.AreEquivalent(
                    id.Concat(entity.Properties.Items.Select(p => (p.Name, FilterType(p.Type)))).ToList(),
                    Properties(Type(className + "Filter")));

                if (entity is Edge edge)
                {
                    CheckEdgeFilter(edge, Type(className + "Filter"), FilterType);
                    CheckEdgeQueries(edge);
                }
                else
                {
                    CheckNodeQueries(entity);
                }
            }

            Assert.IsFalse(queryable.IsQueryableProperty("Other", "Name"));

            Type FilterType(string type)
            {
                return type switch
                {
                    "Id" => typeof(IdFilter),
                    "String" => typeof(StringFilter),
                    "DateTime" => typeof(DateTimeFilter),
                    "Int" => typeof(IntFilter),
                    _ => typeof(EnumFilter<>).MakeGenericType(Type(type)),
                };
            }

            // Calls the generated extension method for this graph, and returns the last part of the query it makes
            object? Call(string extensions, string method, Type sourceType, params object?[] arguments)
            {
                var query = GraphlessDB.Collections.ImmutableTree<string, GraphQueryNode>.Empty;
                var source = sourceType.GetGenericTypeDefinition() == typeof(FluentGraphQuery<>)
                    ? Activator.CreateInstance(sourceType, null, query, string.Empty)!
                    : Activator.CreateInstance(sourceType, null, GraphlessDB.Collections.ImmutableTreeExtensions.AddNode(query, "0", new GraphQueryNode(new NodeByIdQuery("1", false, null))), "0")!;
                var found = assembly.GetType($"GraphlessDB.{extensions}", throwOnError: true)!
                    .GetMethods()
                    .Single(m => m.Name == method && m.GetParameters()[0].ParameterType == sourceType);
                var result = (IFluentQuery)found.Invoke(null, [source, .. arguments])!;
                return result;
            }

            void CheckNodeQueries(Entity node)
            {
                var graph = typeof(FluentGraphQuery<>).MakeGenericType(Type(name));
                Assert.AreEqual("7", ((NodeByIdQuery)Last(Call("FluentGraphQueryExtensions", node.Name, graph, "7"))).Id);
                Assert.AreEqual("7", ((NodeOrDefaultByIdQuery)Last(Call("FluentGraphQueryExtensions", node.Name + "OrDefault", graph, "7"))).Id);
                var (order, filter) = (Activator.CreateInstance(Type(node.Name + "Order")), Activator.CreateInstance(Type(node.Name + "Filter")));
                var nodes = (NodeConnectionQuery)Last(Call("FluentGraphQueryExtensions", node.Name + "s", graph, order, filter));
                Assert.AreEqual(node.Name, nodes.Type);
                Assert.AreSame(order, nodes.Order);
                Assert.AreSame(filter, nodes.Filter);
            }

            void CheckEdgeQueries(Edge e)
            {
                var (order, filter) = (Activator.CreateInstance(Type(e.Name + "EdgeOrder")), Activator.CreateInstance(Type(e.Name + "EdgeFilter")));
                foreach (var source in new[] { typeof(FluentNodeQuery<,>), typeof(FluentNodeOrDefaultQuery<,>), typeof(FluentNodeConnectionQuery<,>) })
                {
                    var extensions = source.Name.Split('`')[0] + "Extensions";
                    Type From(string node)
                    {
                        return source.MakeGenericType(Type(name), Type(node));
                    }

                    var outwards = (InToEdgeConnectionQuery)Last(Call(extensions, e.Out.FriendlyName + "Edges", From(e.In.NodeName), order, filter));
                    Assert.AreEqual((e.Name + "Edge", e.In.NodeName, e.Out.NodeName), (outwards.EdgeTypeName, outwards.NodeInTypeName, outwards.NodeOutTypeName));
                    Assert.AreSame(order, outwards.Order);
                    Assert.AreSame(filter, outwards.Filter);

                    var inwards = (OutToEdgeConnectionQuery)Last(Call(extensions, e.In.FriendlyName + "Edges", From(e.Out.NodeName), order, filter));
                    Assert.AreEqual((e.Name + "Edge", e.In.NodeName, e.Out.NodeName), (inwards.EdgeTypeName, inwards.NodeInTypeName, inwards.NodeOutTypeName));
                    Assert.AreSame(order, inwards.Order);
                    Assert.AreSame(filter, inwards.Filter);

                    Assert.IsInstanceOfType<OutFromEdgeConnectionQuery>(Last(Call(extensions, e.Out.FriendlyName, From(e.In.NodeName), order, filter)));
                    Assert.IsInstanceOfType<InFromEdgeConnectionQuery>(Last(Call(extensions, e.In.FriendlyName, From(e.Out.NodeName), order, filter)));
                    if (e.In.NodeName == e.Out.NodeName)
                    {
                        var both = $"{e.In.FriendlyName}And{e.Out.FriendlyName}";
                        var edges = (InAndOutToEdgeConnectionQuery)Last(Call(extensions, both + "Edges", From(e.In.NodeName), order, filter));
                        Assert.AreSame(order, edges.Order);
                        Assert.AreSame(filter, edges.Filter);
                        Assert.IsInstanceOfType<InAndOutFromEdgeConnectionQuery>(Last(Call(extensions, both, From(e.In.NodeName), order, filter)));
                    }
                }
            }
        }

        private static GraphQuery Last(object? query)
        {
            var fluent = (IFluentQuery)query!;
            return GraphlessDB.Collections.ImmutableTreeExtensions.GetNode(fluent.Query, fluent.Key).Query;
        }

        private static void CheckEdgeFilter(Edge edge, Type type, Func<string, Type> filterType)
        {
            var filter = (IEdgeFilter)Activator.CreateInstance(type)!;
            var expected = (edge.Name + "Edge", edge.In.NodeName, edge.Out.NodeName);
            var none = filter.GetEdgeFilter()!;
            Assert.AreEqual(expected, (none.EdgeTypeName, none.NodeInTypeName, none.NodeOutTypeName));
            Assert.AreEqual(0, none.ValueFilterItems.Count);
            foreach (var property in edge.Properties.Items)
            {
                var one = (IEdgeFilter)Activator.CreateInstance(type)!;
                var value = Activator.CreateInstance(filterType(property.Type))!;
                type.GetProperty(property.Name)!.SetValue(one, value);
                var item = one.GetEdgeFilter()!.ValueFilterItems.Single();
                Assert.AreEqual(property.Name, item.Name);
                Assert.IsInstanceOfType(item.Value, value is IHasValueFilter ? typeof(EnumFilter) : value.GetType());
            }
        }

        private static List<(string, Type)> Properties(Type type)
        {
            return [.. type.GetProperties().Select(p => (p.Name, p.PropertyType))];
        }
    }
}
