using System;
using System.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record Transaction(
          string Id,
          TransactionState State,
          int Version,
          DateTime LastUpdateDateTime,
          ImmutableList<RequestRecord> Requests)
    {
        public static Transaction CreateNew(TimeProvider? timeProvider = null)
        {
            return new Transaction(Guid.NewGuid().ToString(), TransactionState.Active, 1, (timeProvider ?? TimeProvider.System).GetUtcNow().UtcDateTime, []);
        }

        public TransactionId GetId()
        {
            return new TransactionId(Id);
        }

        public TransactionVersion GetVersion()
        {
            return new TransactionVersion(Id, Version);
        }
    }
}
