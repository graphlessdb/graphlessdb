using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record RunHouseKeepingRequest(
        int Limit,
        TimeSpan DeleteAfterDuration,
        TimeSpan RollbackAfterDuration);
}
