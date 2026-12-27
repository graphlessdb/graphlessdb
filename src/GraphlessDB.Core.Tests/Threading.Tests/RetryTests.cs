using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Threading.Tests
{
    [TestClass]
    public sealed class RetryTests
    {
        private static readonly TimeSpan s_forever = TimeSpan.FromDays(1);

        private static async Task RunAsync(bool hasValue, Func<Task> func, Func<RetryConditionRequest, RetryConditionResponse> condition, CancellationToken cancellationToken, TimeProvider? timeProvider = null)
        {
            var options = new RetryOptions { Condition = condition, TimeProvider = timeProvider ?? TimeProvider.System };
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
            var clock = new TestClock();
            var times = new List<long>();
            await RunAsync(hasValue, () =>
            {
                times.Add(clock.GetTimestamp());
                return times.Count < 3 ? throw new InvalidOperationException() : Task.CompletedTask;
            }, request => new RetryConditionResponse(true, TimeSpan.FromHours(request.RetryAttempt + 1)), CancellationToken.None, clock);
            CollectionAssert.AreEqual(new[] { TimeSpan.FromHours(1), TimeSpan.FromHours(2) }, clock.Waits);
            Assert.AreEqual(TimeSpan.FromHours(1), clock.GetElapsedTime(times[0], times[1]));
            Assert.AreEqual(TimeSpan.FromHours(2), clock.GetElapsedTime(times[1], times[2]));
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
