using System;
using System.Collections.Generic;
using System.Threading;

namespace GraphlessDB
{
    internal sealed class TestClock : TimeProvider
    {
        public static readonly TestClock Shared = new() { Step = TimeSpan.FromMilliseconds(1) };

        private static readonly DateTimeOffset s_start = new(2024, 1, 31, 12, 0, 0, TimeSpan.Zero);

        private readonly Lock _lock = new();
        private readonly List<TimeSpan> _waits = [];
        private long _ticks;

        public static DateTime Now => Shared.GetUtcNow().UtcDateTime;

        public TimeSpan Step { get; init; }

        public List<TimeSpan> Waits
        {
            get
            {
                lock (_lock)
                {
                    return [.. _waits];
                }
            }
        }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override DateTimeOffset GetUtcNow()
        {
            return s_start.AddTicks(Interlocked.Add(ref _ticks, Step.Ticks));
        }

        public override long GetTimestamp()
        {
            return Interlocked.Read(ref _ticks);
        }

        public void Add(TimeSpan time)
        {
            Interlocked.Add(ref _ticks, time.Ticks);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            lock (_lock)
            {
                _waits.Add(dueTime);
            }

            Add(dueTime);
            return TimeProvider.System.CreateTimer(callback, state, TimeSpan.FromMilliseconds(1), Timeout.InfiniteTimeSpan);
        }
    }
}
