/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Threading.Tests
{
    [TestClass]
    public sealed class RetryTests
    {
        private static readonly TimeSpan s_forever = TimeSpan.FromDays(1);

        // Runs with or without a value, which must behave the same
        private static async Task RunAsync(bool hasValue, Func<Task> func, Func<RetryConditionRequest, RetryConditionResponse> condition, CancellationToken cancellationToken)
        {
            var options = new RetryOptions { Condition = condition };
            if (!hasValue)
            {
                await Retry.RunAsync(func, options, cancellationToken);
                return;
            }

            var value = await Retry.RunAsync(async () =>
            {
                await func();
                return 7;
            }, options, cancellationToken);
            Assert.AreEqual(7, value);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(false)]
        [DataRow(true)]
        public async Task WhatSucceedsRunsOnce(bool hasValue)
        {
            var count = 0;
            await RunAsync(hasValue, () =>
            {
                count++;
                return Task.CompletedTask;
            }, _ => throw new InvalidOperationException("Nothing failed"), CancellationToken.None);
            Assert.AreEqual(1, count);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(false)]
        [DataRow(true)]
        public async Task EachErrorIsAskedAboutWithItsNumber(bool hasValue)
        {
            using var source = new CancellationTokenSource();
            var errors = new List<Exception>();
            var requests = new List<RetryConditionRequest>();
            await RunAsync(hasValue, () =>
            {
                if (errors.Count == 3)
                {
                    return Task.CompletedTask;
                }

                errors.Add(new InvalidOperationException($"{errors.Count}"));
                throw errors[^1];
            }, request =>
            {
                requests.Add(request);
                return RetryConditionResponse.Default;
            }, source.Token);
            CollectionAssert.AreEqual(
                new[] { new RetryConditionRequest(0, errors[0], source.Token), new(1, errors[1], source.Token), new(2, errors[2], source.Token) },
                requests);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(false)]
        [DataRow(true)]
        public async Task TheErrorIsThrownWhenItIsNotTriedAgain(bool hasValue)
        {
            var errors = new List<Exception>();
            var thrown = await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => RunAsync(
                hasValue,
                () =>
                {
                    errors.Add(new InvalidOperationException());
                    throw errors[^1];
                },
                request => new RetryConditionResponse(request.RetryAttempt < 1, TimeSpan.Zero),
                CancellationToken.None));
            Assert.AreEqual(2, errors.Count);
            Assert.AreSame(errors[1], thrown);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(false)]
        [DataRow(true)]
        public async Task ItWaitsBeforeItTriesAgain(bool hasValue)
        {
            var times = new List<long>();
            await RunAsync(hasValue, () =>
            {
                times.Add(Stopwatch.GetTimestamp());
                return times.Count < 2 ? throw new InvalidOperationException() : Task.CompletedTask;
            }, _ => new RetryConditionResponse(true, TimeSpan.FromMilliseconds(200)), CancellationToken.None);
            // The timer may be a little early
            Assert.IsTrue(Stopwatch.GetElapsedTime(times[0], times[1]) >= TimeSpan.FromMilliseconds(150));
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(false)]
        [DataRow(true)]
        public async Task TheWaitEndsWhenItIsCancelled(bool hasValue)
        {
            using var source = new CancellationTokenSource();
            var count = 0;
            await Assert.ThrowsExceptionAsync<TaskCanceledException>(() => RunAsync(
                hasValue,
                () =>
                {
                    count++;
                    throw new InvalidOperationException();
                },
                _ =>
                {
                    source.CancelAfter(10);
                    return new RetryConditionResponse(true, s_forever);
                },
                source.Token));
            Assert.AreEqual(1, count);
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task ItIsTriedAgainAtOnceByDefault()
        {
            var count = 0;
            await Retry.RunAsync(() => ++count < 5 ? throw new InvalidOperationException() : Task.CompletedTask, new RetryOptions(), CancellationToken.None);
            Assert.AreEqual(5, count);
        }
    }
}
