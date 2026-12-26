using System;
using System.Threading;
using System.Threading.Tasks;

namespace GraphlessDB.Storage.Services
{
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
