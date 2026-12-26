/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.DynamoDB.Transactions.Internal.Tests
{
    [TestClass]
    public sealed class TransactionServiceEventsTests
    {
        [TestMethod]
        public void OnResumeTransactionFinishAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnResumeTransactionFinishAsync);
        }

        [TestMethod]
        public void OnResumeTransactionFinishAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnResumeTransactionFinishAsync = Handler;

            Assert.AreEqual(Handler, events.OnResumeTransactionFinishAsync);
        }

        [TestMethod]
        public void OnApplyRequestAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnApplyRequestAsync);
        }

        [TestMethod]
        public void OnApplyRequestAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id, AmazonDynamoDBRequest req, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnApplyRequestAsync = Handler;

            Assert.AreEqual(Handler, events.OnApplyRequestAsync);
        }

        [TestMethod]
        public void OnUpdateFullyAppliedRequestsBeginAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnUpdateFullyAppliedRequestsBeginAsync);
        }

        [TestMethod]
        public void OnUpdateFullyAppliedRequestsBeginAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionVersion ver, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnUpdateFullyAppliedRequestsBeginAsync = Handler;

            Assert.AreEqual(Handler, events.OnUpdateFullyAppliedRequestsBeginAsync);
        }

        [TestMethod]
        public void OnAcquireLockAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnAcquireLockAsync);
        }

        [TestMethod]
        public void OnAcquireLockAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id, AmazonDynamoDBRequest req, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnAcquireLockAsync = Handler;

            Assert.AreEqual(Handler, events.OnAcquireLockAsync);
        }

        [TestMethod]
        public void OnBackupItemImagesAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnBackupItemImagesAsync);
        }

        [TestMethod]
        public void OnBackupItemImagesAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnBackupItemImagesAsync = Handler;

            Assert.AreEqual(Handler, events.OnBackupItemImagesAsync);
        }

        [TestMethod]
        public void OnDoCommitBeginAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnDoCommitBeginAsync);
        }

        [TestMethod]
        public void OnDoCommitBeginAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task<bool> Handler(TransactionId id, CancellationToken ct)
            {
                return Task.FromResult(true);
            }

            events.OnDoCommitBeginAsync = Handler;

            Assert.AreEqual(Handler, events.OnDoCommitBeginAsync);
        }

        [TestMethod]
        public void OnDoRollbackBeginAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnDoRollbackBeginAsync);
        }

        [TestMethod]
        public void OnDoRollbackBeginAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnDoRollbackBeginAsync = Handler;

            Assert.AreEqual(Handler, events.OnDoRollbackBeginAsync);
        }

        [TestMethod]
        public void OnReleaseLocksAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnReleaseLocksAsync);
        }

        [TestMethod]
        public void OnReleaseLocksAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id, bool b, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnReleaseLocksAsync = Handler;

            Assert.AreEqual(Handler, events.OnReleaseLocksAsync);
        }

        [TestMethod]
        public void OnReleaseLockFromOtherTransactionAsyncInitiallyNull()
        {
            var events = new TransactionServiceEvents();

            Assert.IsNull(events.OnReleaseLockFromOtherTransactionAsync);
        }

        [TestMethod]
        public void OnReleaseLockFromOtherTransactionAsyncCanBeSet()
        {
            var events = new TransactionServiceEvents();
            static Task Handler(TransactionId id1, TransactionId id2, CancellationToken ct)
            {
                return Task.CompletedTask;
            }

            events.OnReleaseLockFromOtherTransactionAsync = Handler;

            Assert.AreEqual(Handler, events.OnReleaseLockFromOtherTransactionAsync);
        }
    }
}
