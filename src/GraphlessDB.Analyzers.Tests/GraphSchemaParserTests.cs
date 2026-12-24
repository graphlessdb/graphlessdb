/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Linq;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Analyzers.Tests
{
    [TestClass]
    public sealed class GraphSchemaParserTests
    {
        private static string Describe(string schema)
        {
            var graph = GraphSchemaParser.Default.Parse("App", "Graph", schema);
            return string.Join("; ", graph.Enums.Items.Select(e => $"enum {e.Name}({string.Join(",", e.Values.Items)})")
                .Concat(graph.Entities.Items.Select(e =>
                    (e is Edge edge ? $"edge {e.Name}[{edge.In.FriendlyName}:{edge.In.NodeName}>{edge.Out.FriendlyName}:{edge.Out.NodeName}]" : $"node {e.Name}")
                    + $"({string.Join(",", e.Properties.Items.Select(p => $"{p.Name}:{p.Type}"))})")));
        }

        [TestMethod]
        public void SchemaIsReadAsWritten()
        {
            Assert.AreEqual(
                "enum Colour(Red,Green); node User(CreatedAt:DateTime,Name:String,Age:Int); edge Likes[By:User>Of:User](Since:DateTime)",
                Describe("enum Colour {\nRed\n  Green\n}\r\nnode User {\n  CreatedAt: DateTime\n  Name: String\n  Age :Int\n}\nedge Likes {\n  in By: User\n  out Of: User\n  Since: DateTime\n}"));
        }

        [TestMethod]
        public void Bug118BlankLinesAreAllowed()
        {
            Assert.AreEqual(
                "enum Colour(Red,Green); node User(CreatedAt:DateTime); edge Likes[By:User>Of:User]()",
                Describe("\nenum Colour {\n\nRed\n  \nGreen\n}\n\nnode User {\n\n  CreatedAt: DateTime\n\n}\n\nedge Likes {\n\n  in By: User\n\n  out Of: User\n}\n\n"));
        }

        [TestMethod]
        [DataRow("node User {\nCreatedAt: DateTime\nName: String")]
        [DataRow("enum Colour {\nRed")]
        [DataRow("edge Likes {\nin By: User\nout Of: User")]
        [DataRow("edge Likes {\n}")]
        [DataRow("edge Likes {\nin By: User\n}")]
        [DataRow("edge Likes {\nout Of: User\n}")]
        [DataRow("edge Likes {\nin : User\nout Of: User\n}")]
        [DataRow("node {\nCreatedAt: DateTime\n}")]
        [DataRow("node  {\nCreatedAt: DateTime\n}")]
        [DataRow("node User {\nCreatedAt: DateTime\nName:\n}")]
        [DataRow("node User {\nCreatedAt: DateTime\n: String\n}")]
        [DataRow("node User {\nCreatedAt: DateTime\nName\n}")]
        [DataRow("other User {\n}")]
        public void Bug119IncompleteSchemasAreRefused(string schema)
        {
            Assert.ThrowsException<InvalidOperationException>(() => Describe(schema));
        }

        [TestMethod]
        [DataRow("node User {\nCreatedAt: DateTime\n}\nnode User {\nCreatedAt: DateTime\n}", "'User'")]
        [DataRow("node User {\nCreatedAt: DateTime\n}\nnode LikesEdge {\nCreatedAt: DateTime\n}\nedge Likes {\nin By: User\nout Of: User\n}", "'LikesEdge'")]
        public void Bug120NamesUsedTwiceAreReported(string schema, string expected)
        {
            var error = Assert.ThrowsException<InvalidOperationException>(() => Describe(schema));
            Assert.IsTrue(error.Message.Contains(expected, StringComparison.Ordinal), error.Message);
        }

        [TestMethod]
        [DataRow("node User {\n}")]
        [DataRow("node User {\nCreatedAt: String\n}")]
        public void Bug121NodesMustHaveCreatedAt(string schema)
        {
            var error = Assert.ThrowsException<InvalidOperationException>(() => Describe(schema));
            Assert.IsTrue(error.Message.Contains("'User' must have 'CreatedAt: DateTime'", StringComparison.Ordinal), error.Message);
        }
    }
}
