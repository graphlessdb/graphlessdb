using System;

namespace GraphlessDB.Threading
{
    public sealed class RetryOptions
    {
        public RetryOptions()
        {
            Condition = _ => RetryConditionResponse.Default;
        }

        public Func<RetryConditionRequest, RetryConditionResponse> Condition { get; set; }

        public TimeProvider TimeProvider { get; set; } = TimeProvider.System;
    }
}
