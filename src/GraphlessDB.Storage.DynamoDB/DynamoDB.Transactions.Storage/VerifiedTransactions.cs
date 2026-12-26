using System;
using Decision = GraphlessDB.Verified.TransactionDecision;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    internal static class VerifiedTransactions
    {
        public static Decision._IState ToVerified(this TransactionState state)
        {
            return state switch
            {
                TransactionState.Active => Decision.State.create_Active(),
                TransactionState.Committing => Decision.State.create_Committing(),
                TransactionState.Committed => Decision.State.create_Committed(),
                TransactionState.RollingBack => Decision.State.create_RollingBack(),
                TransactionState.RolledBack => Decision.State.create_RolledBack(),
                _ => throw new NotSupportedException($"Transaction state {state} not supported"),
            };
        }

        public static TransactionState FromVerified(this Decision._IState state)
        {
            return state switch
            {
                Decision.State_Active => TransactionState.Active,
                Decision.State_Committing => TransactionState.Committing,
                Decision.State_Committed => TransactionState.Committed,
                Decision.State_RollingBack => TransactionState.RollingBack,
                Decision.State_RolledBack => TransactionState.RolledBack,
                _ => throw new NotSupportedException(),
            };
        }

        public static Exception ToRefusal(this Transaction transaction, string otherwise, Exception innerException)
        {
            return transaction.State switch
            {
                TransactionState.Committing => new TransactionCommittedException(transaction.Id, "Transaction is already committing", innerException),
                TransactionState.Committed => new TransactionCommittedException(transaction.Id, "Transaction is already committed", innerException),
                TransactionState.RollingBack => new TransactionRolledBackException(transaction.Id, "Transaction is already rolling back", innerException),
                TransactionState.RolledBack => new TransactionRolledBackException(transaction.Id, "Transaction is already rolled back", innerException),
                TransactionState.Active or _ => new TransactionException(transaction.Id, otherwise, innerException),
            };
        }
    }
}
