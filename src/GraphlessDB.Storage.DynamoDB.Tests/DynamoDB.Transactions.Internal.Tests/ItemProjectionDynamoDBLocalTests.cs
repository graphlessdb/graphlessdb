/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Storage.Services.Tests;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Transactions.Internal.Tests
{
    /// <summary>
    /// Checks that ItemProjection does the same as DynamoDB.
    /// </summary>
    [TestClass]
    public sealed class ItemProjectionDynamoDBLocalTests
    {
        private static readonly string s_tableName = $"projection-{Guid.NewGuid():N}";

        private static readonly Dictionary<string, string> s_names = new() { ["#m"] = "map", ["#x"] = "x.y" };

        private static AmazonDynamoDBClient? s_client;

        [ClassInitialize]
        public static async Task ClassInitializeAsync(TestContext _)
        {
            s_client = DynamoDBLocalGraphTable.TryCreateClient();
            if (s_client != null)
            {
                await DynamoDBLocalGraphTable.CreateAsync(s_client, s_tableName);
                await s_client.PutItemAsync(s_tableName, Item());
            }
        }

        [ClassCleanup]
        public static async Task ClassCleanupAsync()
        {
            if (s_client != null)
            {
                await s_client.DeleteTableAsync(s_tableName);
                s_client.Dispose();
            }
        }

        [TestMethod]
        [DataRow(null)]
        [DataRow("Subject")]
        [DataRow("Predicate, words")]
        [DataRow("words")]
        [DataRow("nothing")]
        [DataRow("#m")]
        [DataRow("#m.a")]
        [DataRow("#m.a, #m.nested.b")]
        [DataRow("#m.nothing")]
        [DataRow("#m.#x")]
        [DataRow("words.a")]
        [DataRow("words[0]")]
        [DataRow("things[1]")]
        [DataRow("things[2], things[0]")]
        [DataRow("things[9]")]
        [DataRow("things[2].c, words")]
        [DataRow("#m.nested.deep[1][0]")]
        public async Task MatchesDynamoDB(string? expression)
        {
            if (s_client == null)
            {
                Assert.Inconclusive(DynamoDBLocalGraphTable.SkipReason);
            }

            // DynamoDB rejects names that are not used
            var names = s_names.Where(n => expression?.Contains(n.Key, StringComparison.Ordinal) ?? false).ToDictionary(n => n.Key, n => n.Value);
            var projection = new ItemProjection(expression, names, Key().Keys);
            var expected = await ReadAsync(expression, names);

            Assert.AreEqual(Show(expected), Show(projection.Apply(Item())));
            Assert.AreEqual(Show(expected), Show(projection.RemoveAdded(await ReadAsync(projection.RequestExpression, projection.RequestNames))));
        }

        private static async Task<Dictionary<string, AttributeValue>> ReadAsync(string? expression, Dictionary<string, string> names)
        {
            var response = await s_client!.GetItemAsync(new GetItemRequest
            {
                TableName = s_tableName,
                Key = Key(),
                ConsistentRead = true,
                ProjectionExpression = expression,
                ExpressionAttributeNames = names.Count > 0 ? names : null,
            });
            return response.Item ?? [];
        }

        private static Dictionary<string, AttributeValue> Key()
        {
            return new() { ["Subject"] = new AttributeValue("subject"), ["Predicate"] = new AttributeValue("predicate") };
        }

        private static Dictionary<string, AttributeValue> Item()
        {
            return new(Key())
            {
                ["words"] = new AttributeValue("some text"),
                ["map"] = Map(
                    ("a", new AttributeValue("1")),
                    ("x.y", new AttributeValue("2")),
                    ("nested", Map(("b", new AttributeValue("3")), ("deep", List(new AttributeValue("4"), List(new AttributeValue("5"))))))),
                ["things"] = List(new AttributeValue("6"), new AttributeValue("7"), Map(("c", new AttributeValue("8")), ("d", new AttributeValue("9")))),
            };
        }

        private static AttributeValue Map(params (string Name, AttributeValue Value)[] attributes)
        {
            return new AttributeValue { M = attributes.ToDictionary(a => a.Name, a => a.Value) };
        }

        private static AttributeValue List(params AttributeValue[] elements)
        {
            return new AttributeValue { L = [.. elements] };
        }

        private static string Show(Dictionary<string, AttributeValue> attributes)
        {
            return $"{{{string.Join(",", attributes.OrderBy(a => a.Key, StringComparer.Ordinal).Select(a => $"{a.Key}={Show(a.Value)}"))}}}";
        }

        private static string Show(AttributeValue value)
        {
            return value.S ?? (value.L?.Count > 0 ? $"[{string.Join(",", value.L.Select(Show))}]" : Show(value.M ?? []));
        }
    }
}
