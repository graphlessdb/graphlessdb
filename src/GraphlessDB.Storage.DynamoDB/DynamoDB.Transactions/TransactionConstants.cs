namespace GraphlessDB.DynamoDB.Transactions
{
    public static class TransactionConstants
    {
        public const int ItemLockAcquireAttempts = 3;
        public const int ItemCommitAttempts = 2;
        public const int TxLockAcquireAttempts = 2;
        public const int TxLockContentionResolutionAttempts = 3;
        public const string BooleanTrueAttrVal = "1";
    }
}
