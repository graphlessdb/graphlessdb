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
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    /// <summary>
    /// When a mutation is tried again, and how long it waits first, with a clock that only goes on when it waits.
    /// src/Verification/tla/Retries.tla specifies the same.
    /// </summary>
    [TestClass]
    public sealed class MutationTests
    {
        private sealed class Clock : TimeProvider
        {
            private TimeSpan _now;

            public List<TimeSpan> Waits { get; } = [];

            public Action OnWait { get; set; } = () => { };

            public override long TimestampFrequency => TimeSpan.TicksPerSecond;

            public override long GetTimestamp()
            {
                return _now.Ticks;
            }

            // It is cancelled when the wait has just ended
            public CancellationTokenSource? CancelledAfterWait { get; set; }

            public void Add(TimeSpan time)
            {
                _now += time;
            }

            public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            {
                Waits.Add(dueTime);
                _now += dueTime;
                OnWait();
                if (CancelledAfterWait is { } source)
                {
                    // What was registered last runs first, so the wait has ended when it hears of it
                    return new Timer(_ =>
                    {
                        source.Token.Register(() => callback(state));
                        source.Cancel();
                    }, null, TimeSpan.FromMilliseconds(50), Timeout.InfiniteTimeSpan);
                }

                return new Timer(_ => callback(state), null, TimeSpan.FromMilliseconds(1), Timeout.InfiniteTimeSpan);
            }
        }

        private static readonly Func<Exception>[] s_retried =
        [
            () => new GraphlessDBThroughputExceededException(),
            () => new GraphlessDBConcurrencyException(),
            () => new HttpRequestException(),
        ];

        private static async Task WithServiceAsync(Clock? clock, Func<IGraphQueryExecutionService, Task> action, MessageLog? log = null)
        {
            var services = new ServiceCollection()
                .AddGraphlessDBGraphOptions(o => (o.TableName, o.GraphName, o.PartitionCount) = ("t", "g", 1))
                .AddLogging(b => _ = log == null ? b : b.ClearProviders().AddProvider(log))
                .AddGraphlessDBWithInMemoryDB()
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>();
            if (clock != null)
            {
                services.AddSingleton<TimeProvider>(clock);
            }

            await using var provider = services.BuildServiceProvider();
            using var scope = provider.CreateScope();
            await action(scope.ServiceProvider.GetRequiredService<IGraphQueryExecutionService>());
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(0)]
        [DataRow(1)]
        [DataRow(2)]
        public async Task ItWaitsLongerOrShorterEachTime(int error)
        {
            var clock = new Clock();
            var (isShorter, isLonger) = (false, false);
            await WithServiceAsync(clock, async service =>
            {
                for (var run = 0; run < 40; run++)
                {
                    clock.Waits.Clear();
                    var count = 0;
                    await service.MutateAsync(() => count++ < 3 ? throw s_retried[error]() : Task.CompletedTask, CancellationToken.None);
                    Assert.AreEqual(4, count);
                    Assert.AreEqual(3, clock.Waits.Count);
                    Assert.AreEqual(TimeSpan.FromSeconds(0.2), clock.Waits[0]);
                    for (var i = 1; i < 3; i++)
                    {
                        var ratio = clock.Waits[i] / clock.Waits[i - 1];
                        Assert.IsTrue(ratio is >= 0.74 and <= 1.76, $"{ratio}");
                        isShorter |= ratio < 1;
                        isLonger |= ratio > 1.4;
                    }
                }
            });

            Assert.IsTrue(isShorter && isLonger);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(false)]
        [DataRow(true)]
        public async Task ItIsNotTriedAgainAfterAMinute(bool isLate)
        {
            var (clock, count) = (new Clock(), 0);
            Task Mutate(IGraphQueryExecutionService service)
            {
                return service.MutateAsync(() =>
            {
                // The wait of 0.2 seconds ends at exactly a minute, or just after it
                clock.Add(TimeSpan.FromSeconds(59.8) + (isLate ? TimeSpan.FromTicks(1) : TimeSpan.Zero));
                return count++ == 0 ? throw new GraphlessDBConcurrencyException() : Task.CompletedTask;
            }, CancellationToken.None);
            }

            await WithServiceAsync(clock, service => isLate ? Assert.ThrowsExceptionAsync<TimeoutException>(() => Mutate(service)) : Mutate(service));
            Assert.AreEqual(isLate ? 1 : 2, count);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(0)]
        [DataRow(1)]
        [DataRow(2)]
        public async Task TheWaitEndsWhenItIsCancelled(int error)
        {
            using var source = new CancellationTokenSource();
            var (clock, count) = (new Clock { OnWait = source.Cancel }, 0);
            await WithServiceAsync(clock, service => Assert.ThrowsExceptionAsync<TaskCanceledException>(() => service.MutateAsync(() =>
            {
                count++;
                throw s_retried[error]();
            }, source.Token)));
            Assert.AreEqual(1, count);
        }

        [TestMethod]
        [Timeout(30000)]
        [DataRow(0, "ProvisionedThroughputExceededException")]
        [DataRow(1, "GraphConcurrencyException")]
        [DataRow(2, "HttpRequestException")]
        public async Task TheLastErrorIsThrownIfItIsCancelledAfterTheWait(int error, string name)
        {
            using var source = new CancellationTokenSource();
            using var log = new MessageLog();
            var expected = s_retried[error]();
            await WithServiceAsync(new Clock { CancelledAfterWait = source }, async service =>
            {
                try
                {
                    await service.MutateAsync(() => throw expected, source.Token);
                    Assert.Fail("It did not fail");
                }
                catch (Exception actual) when (actual is not AssertFailedException)
                {
                    Assert.AreSame(expected, actual);
                }
            }, log);
            Assert.AreEqual($"{name} caught, will retry. RetryIntervalSeconds=0.2", string.Join("\n", log.Messages));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task ItUsesTheTimeOfTheSystemByDefault()
        {
            var count = 0;
            var started = Stopwatch.GetTimestamp();
            await WithServiceAsync(null, service => service.MutateAsync(
                () => count++ == 0 ? throw new GraphlessDBConcurrencyException() : Task.CompletedTask, CancellationToken.None));
            // The timer may be a little early
            Assert.IsTrue(Stopwatch.GetElapsedTime(started) >= TimeSpan.FromMilliseconds(150));
        }
    }
}
