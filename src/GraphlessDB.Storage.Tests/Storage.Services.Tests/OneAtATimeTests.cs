using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Storage.Services.Tests
{
    [TestClass]
    public sealed class OneAtATimeTests
    {
        [TestMethod]
        [Timeout(30000)]
        public async Task ActionsAreRunOneAtATime()
        {
            using var turns = new OneAtATime();
            var (first, log) = (new TaskCompletionSource(), new List<string>());
            var one = turns.RunAsync(async () =>
            {
                log.Add("1 begins");
                await first.Task;
                log.Add("1 ends");
            }, default);
            var two = turns.RunAsync(() =>
            {
                log.Add("2");
                return Task.CompletedTask;
            }, default);
            first.SetResult();
            await Task.WhenAll(one, two);
            Assert.AreEqual("1 begins, 1 ends, 2", string.Join(", ", log));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task OneThatAnActionAsksForIsNotRunUntilTheActionHasEnded()
        {
            using var turns = new OneAtATime();
            var (ended, log) = (new TaskCompletionSource(), new List<string>());
            Task Add(string name)
            {
                return turns.RunAsync(() =>
            {
                log.Add(name);
                return Task.CompletedTask;
            }, default);
            }

            Task? later = null;
            await turns.RunAsync(async () =>
            {
                await Add("within");
                later = Task.Run(async () =>
                {
                    await ended.Task;
                    await Add("after");
                });
            }, default);
            ended.SetResult();
            await later!;
            Assert.AreEqual("after", string.Join(", ", log));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task NothingIsRunOnceItIsCancelledOrDisposed()
        {
            var turns = new OneAtATime();
            await Assert.ThrowsExceptionAsync<OperationCanceledException>(() => turns.RunAsync(() => throw new NotSupportedException(), new CancellationToken(true)));
            turns.Dispose();
            await Assert.ThrowsExceptionAsync<ObjectDisposedException>(() => turns.RunAsync(() => throw new NotSupportedException(), default));
        }
    }
}
