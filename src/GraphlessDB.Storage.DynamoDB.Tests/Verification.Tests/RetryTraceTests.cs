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
using System.Linq;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Tests;
using GraphlessDB.Threading;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    /// <summary>
    /// Records what is tried again after an error, for TLC to check that Retries.tla allows it.
    /// utils/run-traces.sh runs this and then TLC. Otherwise the recordings are only checked for what they cover.
    /// </summary>
    [TestClass]
    public sealed class RetryTraceTests
    {
        private const int RunCount = 80;

        [TestMethod]
        [Timeout(120000)]
        public async Task RetryRunsAreRecorded()
        {
            var recordings = Enumerable.Range(StoreCallTraceTests.FirstSeed, RunCount).Select(seed => new Recording(seed)).ToList();
            await Task.WhenAll(recordings.Select(r => r.RunAsync()));
            var runs = recordings.ConvertAll(r => r.Lines.ConvertAll(line => line()));
            await StoreCallTraceTests.WriteAsync("TraceRetry", "TraceRetries", runs, """
                  Callers = {1}  FirstWait = 200  MaxTime = 60000  Design = "Fixed"
                """);
            StoreCallTraceTests.AssertCovers(runs, "Begin", "Cancel", "Tried", "Asked", "Waited", "Ended", "Stopped");
            foreach (var how in new[] { "value", "error", "gaveUp", "late", "cancelled" })
            {
                Assert.IsTrue(runs.Any(run => run.Any(l => l.Contains($"how |-> \"{how}\"", StringComparison.Ordinal))), $"None ended with {how}");
            }

            Assert.IsTrue(recordings.Any(r => r.IsLastErrorThrownOnCancel), "None was cancelled at the end of a wait");
        }

        /// <summary>
        /// A caller who does several things in turn, with a clock that only goes on when it waits.
        /// </summary>
        private sealed class Recording : TimeProvider
        {
            private sealed record Waiting(long Milliseconds);

            private readonly Random _random;
            private readonly List<object> _waits = [];
            private long _now;
            private CancellationToken _token;
            private Action _cancel = () => { };
            private int _number;
            private bool _isSlow;

            public Recording(int seed)
            {
#pragma warning disable CA5394 // Not used for security
                _random = new Random(seed);
            }

            public List<Func<string>> Lines { get; } = [];

            public bool IsLastErrorThrownOnCancel { get; private set; }

            public override long TimestampFrequency => 1000;

            public override long GetTimestamp()
            {
                return _now;
            }

            // A wait, which can be cancelled while it goes on or just as it ends
            public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
            {
                var token = _token;
                _ = Task.Run(async () =>
                {
                    var how = _random.Next(12);
                    if (how == 0)
                    {
                        Cancel();
                        return;
                    }

                    void End(bool isCancelled)
                    {
                        _now += (long)dueTime.TotalMilliseconds;
                        AddWait((long)dueTime.TotalMilliseconds);
                        if (isCancelled)
                        {
                            Add("Cancel");
                        }

                        callback(state);
                    }

                    if (how == 1)
                    {
                        // What is registered last is called first, and by then it is cancelled
                        await Task.Delay(20);
                        using var _ = token.Register(() => End(true));
                        _cancel();
                        return;
                    }

                    End(false);
                });
                return new Timer(_ => { });
            }

            private void AddWait(long milliseconds)
            {
                var wait = new Waiting(milliseconds);
                _waits.Add(wait);
                var index = _waits.Count;
                Lines.Add(() =>
                {
                    // How long the next one is, if there was one before something else began
                    var next = index < _waits.Count && _waits[index] is Waiting after ? after.Milliseconds : milliseconds;
                    return $"[by |-> 1, kind |-> \"Waited\", wait |-> {milliseconds}, next |-> {next}]";
                });
            }

            private void Add(string kind, string? fields = null)
            {
                Lines.Add(() => $"[by |-> 1, kind |-> \"{kind}\"{(fields == null ? "" : ", ")}{fields}]");
            }

            private static string ToText(bool value)
            {
                return value ? "TRUE" : "FALSE";
            }

            private void Cancel()
            {
                if (!_token.IsCancellationRequested)
                {
                    Add("Cancel");
                    _cancel();
                }
            }

            public async Task RunAsync()
            {
                await using var services = new ServiceCollection()
                    .AddGraphlessDBGraphOptions(o => (o.TableName, o.GraphName, o.PartitionCount) = ("t", "g", 1))
                    .AddLogging()
                    .AddGraphlessDBWithInMemoryDB()
                    .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                    .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>()
                    .AddSingleton<TimeProvider>(this)
                    .BuildServiceProvider();
                using var scope = services.CreateScope();
                var graph = scope.GraphDB();
                for (var i = 0; i < 6; i++)
                {
                    using var cancel = new CancellationTokenSource();
                    (_token, _cancel) = (cancel.Token, cancel.Cancel);
                    _waits.Add(new object());
                    _isSlow = _random.Next(3) == 0;
                    if (_random.Next(12) == 0)
                    {
                        await cancel.CancelAsync();
                    }

                    var isMutation = _random.Next(3) > 0;
                    Add("Begin", $"what |-> \"{(isMutation ? "mutate" : "retry")}\", isCancelled |-> {ToText(cancel.IsCancellationRequested)}");
                    var from = Lines.Count;
                    try
                    {
                        var hasValue = _random.Next(2) == 0;
                        var value = isMutation ? await MutateAsync(graph, hasValue) : await RetryAsync(hasValue);
                        Add("Ended", $"how |-> \"value\", number |-> {value ?? _number}");
                    }
                    // A wait that is cancelled throws this, and otherwise nothing was tried
                    catch (TaskCanceledException)
                    {
                        Add("Ended", "how |-> \"cancelled\"");
                        Add("Stopped");
                    }
                    catch (TimeoutException)
                    {
                        Add("Ended", "how |-> \"late\", number |-> 0");
                    }
                    catch (OperationCanceledException)
                    {
                        Add("Ended", "how |-> \"gaveUp\", number |-> 0");
                    }
                    catch (Exception ex) when (ex.Data["number"] is int number)
                    {
                        IsLastErrorThrownOnCancel |= isMutation && Lines[^1]().Contains("\"Cancel\"", StringComparison.Ordinal);
                        Add("Ended", $"how |-> \"error\", number |-> {number}");
                    }
                }
            }

            private async Task<int?> MutateAsync(IGraphDB graph, bool hasValue)
            {
                if (hasValue)
                {
                    return _random.Next(2) == 0
                        ? await graph.MutateAsync(() => TryAsync(true), _token)
                        : await graph.QueryExecutionService.MutateAsync(() => TryAsync(true), _token);
                }

                await (_random.Next(2) == 0
                    ? graph.MutateAsync(async () => { await TryAsync(true); }, _token)
                    : graph.QueryExecutionService.MutateAsync(async () => { await TryAsync(true); }, _token));
                return null;
            }

            private async Task<int?> RetryAsync(bool hasValue)
            {
                var stopwatch = Stopwatch.StartNew();
                var isWaiting = false;
                var options = new RetryOptions
                {
                    Condition = request =>
                    {
                        var isAgain = _random.Next(5) > 0;
                        var wait = _random.Next(3) * 20;
                        Assert.AreEqual(_token, request.CancellationToken);
                        Add("Asked", $"number |-> {request.Exception.Data["number"]}, attempt |-> {request.RetryAttempt}, isAgain |-> {ToText(isAgain)}, wait |-> {wait}");
                        if (isAgain && _random.Next(6) == 0)
                        {
                            Cancel();
                        }

                        isWaiting = isAgain;
                        stopwatch.Restart();
                        return new RetryConditionResponse(isAgain, TimeSpan.FromMilliseconds(wait));
                    },
                };
                async Task<int> TryAgainAsync()
                {
                    if (isWaiting)
                    {
                        AddWait(stopwatch.ElapsedMilliseconds);
                    }

                    return await TryAsync(false);
                }

                if (hasValue)
                {
                    return await Retry.RunAsync(TryAgainAsync, options, _token);
                }

                await Retry.RunAsync(async () => { await TryAgainAsync(); }, options, _token);
                return null;
            }

            private async Task<int> TryAsync(bool isMutation)
            {
                await Task.Yield();
                var took = _isSlow ? _random.Next(20000) : _random.Next(3) * 10;
                _now += took;
                var number = ++_number;
                var outcome = _random.Next(_isSlow ? 24 : 6) switch { 0 => "ok", 1 => "other", _ => "passing" };
                Add("Tried", $"outcome |-> \"{outcome}\", number |-> {number}, took |-> {took}");
                if (_random.Next(20) == 0)
                {
                    Cancel();
                }

                if (outcome == "ok")
                {
                    return number;
                }

                Exception error = outcome == "other" && isMutation
                    ? new InvalidOperationException()
                    : _random.Next(3) switch
                    {
                        0 => new GraphlessDBThroughputExceededException("Busy"),
                        1 => new GraphlessDBConcurrencyException("Conflict"),
                        _ => new HttpRequestException(),
                    };
                error.Data["number"] = number;
                throw error;
            }
#pragma warning restore CA5394
        }
    }
}
