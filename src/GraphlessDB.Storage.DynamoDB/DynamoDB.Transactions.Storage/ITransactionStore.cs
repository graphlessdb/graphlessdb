using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public interface ITransactionStore
    {
        Task<ImmutableList<Transaction>> ListAsync(
            int limit,
            Func<Transaction, bool> predicate,
            CancellationToken cancellationToken);

        Dictionary<string, AttributeValue> GetKey(
            TransactionId id);

        ConditionCheck GetActiveCheck(
            TransactionId id);

        Task<bool> ContainsAsync(
            TransactionId id,
            CancellationToken cancellationToken);

        Task AddAsync(
             Transaction transaction,
             CancellationToken cancellationToken);

        Task<Transaction> GetAsync(
            TransactionId id,
            bool forceFetch,
            CancellationToken cancellationToken);

        Task<Transaction> UpdateAsync(
            Transaction transaction,
            CancellationToken cancellationToken);

        Task<Transaction> AppendRequestAsync(
            Transaction transaction,
            AmazonDynamoDBRequest request,
            CancellationToken cancellationToken);

        Task RemoveAsync(
            TransactionId id,
            CancellationToken cancellationToken);
    }
}
