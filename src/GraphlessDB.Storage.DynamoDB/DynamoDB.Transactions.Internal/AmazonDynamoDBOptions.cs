using System;

namespace GraphlessDB.DynamoDB.Transactions.Internal
{
    public sealed class AmazonDynamoDBOptions
    {
        public static readonly int DefaultTransactGetItemCountMaxValue = 100;
        public static readonly int DefaultTransactWriteItemCountMaxValue = 100;
        public static readonly int DefaultBatchGetItemCountMaxValue = 100;
        public static readonly int DefaultBatchWriteItemCountMaxValue = 25;
        public static readonly bool DefaultQuickTransactionsEnabled = true;
        public static readonly TimeSpan DefaultTransactionStaleDuration = TimeSpan.FromSeconds(10);

        public AmazonDynamoDBOptions()
        {
            QuickTransactionsEnabled = DefaultQuickTransactionsEnabled;
            TransactGetItemCountMaxValue = DefaultTransactGetItemCountMaxValue;
            TransactWriteItemCountMaxValue = DefaultTransactWriteItemCountMaxValue;
            BatchGetItemCountMaxValue = DefaultBatchGetItemCountMaxValue;
            BatchWriteItemCountMaxValue = DefaultBatchWriteItemCountMaxValue;
            TransactionStaleDuration = DefaultTransactionStaleDuration;
        }

        public bool QuickTransactionsEnabled { get; set; }

        public int TransactGetItemCountMaxValue { get; set; }

        public int TransactWriteItemCountMaxValue { get; set; }

        public int BatchGetItemCountMaxValue { get; set; }

        public int BatchWriteItemCountMaxValue { get; set; }

        public TimeSpan TransactionStaleDuration { get; set; }
    }
}
