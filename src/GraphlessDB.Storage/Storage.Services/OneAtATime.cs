/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
    /// <summary>
    /// Runs actions one at a time, so that events are handled in order. Events.tla in src/Verification/tla shows why.
    /// If an action asks for another, that one is not run, because it could never begin. The first must do its work.
    /// </summary>
    public sealed class OneAtATime : IDisposable
    {
        private readonly SemaphoreSlim _semaphore = new(1);
        private readonly AsyncLocal<object?> _caller = new();
        private volatile object? _running;

        public async Task RunAsync(Func<Task> action, CancellationToken cancellationToken)
        {
            if (_caller.Value != null && _caller.Value == _running)
            {
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            await _semaphore.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var turn = new object();
                _caller.Value = turn;
                _running = turn;
                await action().ConfigureAwait(false);
            }
            finally
            {
                _running = null;
                _semaphore.Release();
            }
        }

        public void Dispose()
        {
            _semaphore.Dispose();
        }
    }
}
