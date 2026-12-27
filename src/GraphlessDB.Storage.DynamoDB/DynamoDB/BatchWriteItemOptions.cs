using System;

namespace GraphlessDB.DynamoDB
{
    public sealed class BatchWriteItemOptions(int batchSize, TimeProvider? timeProvider = null)
    {
        public static readonly BatchWriteItemOptions Default = new(25);

        public int BatchSize { get; } = batchSize;

        public TimeProvider TimeProvider { get; } = timeProvider ?? TimeProvider.System;

        public int? MaxAttempts { get; }

        public TimeSpan InitialBackoff { get; }

        public TimeSpan MaxBackoff { get; }

        public double BackoffMultiplier { get; }
    }
}
