/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using System.Reflection;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// ToReleaseLockTransactWriteItem converts its input for GuardedRelease, which is generated from
    /// src/Verification/LockDecision.dfy, and converts the decision to a request. This checks both conversions for every
    /// input, against a table printed by the Dafny. To change the decision, change the Dafny and run
    /// utils/run-verification.sh, which regenerates the C# and the table.
    /// </summary>
    [TestClass]
    public sealed class LockReleaseConformanceTests
    {
        private const string Ours = "#_TxId = :_TxId_expected";

        private static readonly ItemKey Key = ItemKey.Create(
            "items",
            ImmutableDictionary<string, AttributeValue>.Empty.Add("id", new AttributeValue("item")));

        [TestMethod]
        public void ReleaseDecisionsMatchDafnyModel()
        {
            var method = typeof(VersionedItemStore).GetMethod(
                "ToReleaseLockTransactWriteItem", BindingFlags.NonPublic | BindingFlags.Static);
            Assert.IsNotNull(method, "The method modelled by GuardedRelease has been renamed or removed");

            var rows = File
                .ReadAllLines(Path.Combine(AppContext.BaseDirectory, "ReleaseDecisions.csv"))
                .Skip(1)
                .Select(line => line.Split(','))
                .ToList();
            Assert.AreEqual(5 * 2 * 2 * 3 * 2 * 2 * 2, rows.Count);

            foreach (var row in rows)
            {
                Assert.AreEqual(row[7], Decide(method, row), string.Join(",", row));
            }
        }

        private static string Decide(MethodInfo method, string[] row)
        {
            var transactionId = row[3] switch
            {
                "None" => null,
                "Us" => "us",
                "Them" => "them",
                _ => throw new InvalidDataException(row[3]),
            };

            var state = new ItemTransactionState(
                Key,
                bool.Parse(row[2]),
                transactionId,
                null,
                bool.Parse(row[5]),
                bool.Parse(row[4]),
                new LockedItemRequestAction(Key, 1, Enum.Parse<RequestAction>(row[0])));

            var image = bool.Parse(row[6])
                ? new ItemRecord(Key, ImmutableDictionary<string, ImmutableAttributeValue>.Empty)
                : null;

            try
            {
                return Describe((TransactWriteItem?)method.Invoke(
                    null, [new TransactionId("us"), Key, state, bool.Parse(row[1]), image]));
            }
            catch (TargetInvocationException ex) when (ex.InnerException is NotSupportedException)
            {
                return "Unsupported";
            }
        }

        private static string Describe(TransactWriteItem? write)
        {
            return write switch
            {
                null => "Skip",
                { Delete.ConditionExpression: Ours } => "DeleteRowIfOurs",
                { Delete.ConditionExpression: Ours + " AND attribute_exists(#_TxT)" } => "DeleteRowIfOursAndTransient",
                { Update.ConditionExpression: Ours } => "UnlockIfOurs",
                { Update.ConditionExpression: Ours + " AND attribute_not_exists(#_TxA)" } => "UnlockIfOursAndNotApplied",
                { Put.ConditionExpression: Ours } => "RestoreImageIfOurs",
                _ => "Unrecognised",
            };
        }
    }
}
