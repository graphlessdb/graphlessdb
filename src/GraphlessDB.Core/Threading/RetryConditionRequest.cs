using System;
using System.Threading;

namespace GraphlessDB.Threading
{
    public sealed record RetryConditionRequest(int RetryAttempt, Exception Exception, CancellationToken CancellationToken);
}
