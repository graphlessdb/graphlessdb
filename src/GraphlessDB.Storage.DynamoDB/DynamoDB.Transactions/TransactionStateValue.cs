using System;

namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record TransactionStateValue(
        bool Exists,
        string? TransactionId,
        DateTime? LastUpdatedDate,
        bool IsTransient,
        bool IsApplied);
}
