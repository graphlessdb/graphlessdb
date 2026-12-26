using System;

namespace GraphlessDB.Threading
{
    public sealed record RetryConditionResponse(bool Retry, TimeSpan RetryDelay)
    {
        public static readonly RetryConditionResponse Default = new(true, TimeSpan.Zero);
    }
}
